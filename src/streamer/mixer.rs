use crate::stream_player::PlayerStatus;
use crate::streamer::{
    ControlCommand, ControlHandle, ControlHandleTrait, NO_SEEK, StreamErr, Streamer, add_callback,
};
use core::time::Duration;
use crossbeam_channel::{Sender, bounded, select};
use std::collections::VecDeque;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize};
use std::sync::mpsc::SyncSender;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::thread::JoinHandle;

enum MixerCommand {
    // stop the nth channel
    Stop(usize),
    StopAllButLast, //internal command, see is it required
    SeekChild(usize, f64),
    RewindChild(usize),
    Pause(usize), // I need this even though it can be paused without a command to store the commands in case of rewind(so they need to be replayed)
    //TODO think about pausing, the issue is if its rewinded, and we pause, the question is what next
    //I maybe just unpause if its rewinded, and thats it.
    AddChild(Box<dyn Streamer>, u32, bool), // should we add to the list or not, if we schedule, we add to the list beforehand
    ScheduleAddChild(Box<dyn Streamer>, u32, Duration),
    SetWeight(usize, u32), // since the mixer thread is high priority, we can't have mutex there, we need to set weight in the command thread
}

fn play_child(
    sync_sender: Sender<usize>,
    indices: &mut Vec<Arc<AtomicUsize>>,
    shared_bufs: &mut Vec<Option<Arc<Mutex<VecDeque<f32>>>>>,
    finished_flags: &mut Vec<Arc<AtomicBool>>,
    weights: &mut Vec<Arc<AtomicU32>>,
    children_controls: &mut Vec<ControlHandle>,
    sref: &MixerStreamerElement,
    w: &Arc<AtomicU32>,
    player_status: PlayerStatus,
) {
    let mut s = sref.streamer.get_copy().unwrap(); // TODO check respawning, and see if it can return Box in all the cases (since it will store just static data)
    let index = Arc::new(AtomicUsize::new(0));
    let shared_buf = Arc::new(Mutex::new(VecDeque::new()));

    let finished = s.control_handle().finished;
    let control = s.control_handle();

    let (inner_sender, inner_receiver) = mpsc::sync_channel::<Vec<f32>>(8);
    s.play(player_status, inner_sender);

    let ix = Arc::clone(&index);
    let sb = Arc::clone(&shared_buf);
    let ff = Arc::clone(&finished);
    let ss = sync_sender.clone();
    let j = indices.len();
    thread::spawn(move || {
        while let Ok(samples) = inner_receiver.recv()
            && !ff.load(Acquire)
        {
            sb.lock().unwrap().extend(samples.iter().copied());
            ix.fetch_add(samples.len(), AcqRel);
            ss.send(j).unwrap_or(());
        } // should I mark the stream as stopped?
    });

    indices.push(index);
    shared_bufs.push(Some(shared_buf));
    finished_flags.push(finished);
    weights.push(Arc::clone(w));
    children_controls.push(control);
}

fn play_children(
    sync_sender: Sender<usize>,
    indices: &mut Vec<Arc<AtomicUsize>>,
    shared_bufs: &mut Vec<Option<Arc<Mutex<VecDeque<f32>>>>>,
    finished_flags: &mut Vec<Arc<AtomicBool>>,
    weights: &mut Vec<Arc<AtomicU32>>,
    children_control: &mut Vec<ControlHandle>,
    player_status: PlayerStatus,
    start_media_time: Duration,
    // This is the key, when doing initial play, this is 0, it starts from the beginning (of media time)
    // when doing rewind and seek, we get this time, and only play streams that start after that time and
    // don't end before it
    // all after that we schedule to run fully, the ones we play now we have to seek forward for diff
    streamer_elements: &[MixerStreamerElement],
    streamer_elements_weights: &[AtomicU32], // weights is just the shared vector, when its called here it should be empty
                                             // and the like also are in init state (indices, shared_bufs, finished_flags, childrend_controls...)
) {
    for (sref, w) in streamer_elements
        .iter()
        .zip(streamer_elements_weights.iter())
    {
        // for now this is how it was before, we need to filter and seek
        play_child(
            sync_sender.clone(),
            indices,
            shared_bufs,
            finished_flags,
            weights,
            children_control,
            sref,
            w,
            player_status.clone(),
        );
    }
}

fn apply_to_children(
    cmd: ControlCommand,
    children: &[ControlHandle],
    stopped: &Arc<AtomicBool>,
) -> bool {
    match cmd {
        ControlCommand::Stop => {
            stopped.store(true, Relaxed);
            for c in children {
                let _ = c.stop();
            }
            true
        }
        ControlCommand::Seek(time) => {
            //Mixer seeking is problematic
            // it can happen that the child was added dynamically, so when seek is issued, should it seek form the beginning of that track
            // or since it was added?
            // also because of the dynamic nature, the track length will change, so it will not match the
            // child track length
            // IMO best is to error out on seek here, and instead
            // give a separate Mixer Command where a user can seek/rewind the child

            // TODO after the analysis it is possible to seek the mixer, in the following way:
            // we need to keep track of the start time of each track. For a static mixer
            // all start times are 0
            // when we dymamically add track, we need to query the player to get the current play time
            // and that will be the start time of the new track

            // TODO important
            // the above comment works well for forward seek, but for backward seek things get complicated
            // this should be implemented in the next version, and for the time being just throw an
            // unsupported operation error

            // TODO also important, think about what to do with relative indexes when seeking, do I reset them
            // all to 0 or not?
            for c in children {
                // let _ = c.seek(time);
            }
            false
        }
        ControlCommand::Rewind => {
            for c in children {
                let _ = c.rewind();
            }
            false
        }
        ControlCommand::AddGainFunction(gf) => {
            for c in children {
                let _ = c.add_gain_function(Arc::clone(&gf));
            }
            false
        }
        ControlCommand::RemoveGainFunction => {
            for c in children {
                let _ = c.remove_gain_function();
            }
            false
        }
    }
}

// I am keeping the streamers below in the struct intact, and before playing I am respawing. We don't need to keep a separate list of Streamers like we are doing now in playlist.rs
// We will get the streamers by index from the vector when required
pub struct Mixer {
    weights: Vec<Arc<AtomicU32>>,
    stopped: Arc<AtomicBool>,
    command_tx: Option<Sender<MixerCommand>>,
    // Retained after play() so add() can give new forwarder threads the ping channel.
    sync_sender: Option<Sender<usize>>,
    // Owns the state shared with handles (channel state, play position, transport
    // control); handle() hands out clones so callers keep access after Mixer is moved.
    handle: MixerHandle,
    control_rx: Option<crossbeam_channel::Receiver<ControlCommand>>,
    // When true, output is averaged by 1/total_weight (safe for simultaneous
    // mixing). When false, channels are summed as-is — used for crossfades,
    // where the per-channel fade gains already sum to ~unity.
    normalize_gain: bool,
    last_seek_position: Arc<AtomicU64>,
}

struct MixerShared {
    playing: Arc<AtomicBool>, // if mixer didn't start playing yet, we can't send the commands, they will be ignored
    command_tx: Option<Sender<MixerCommand>>,
    sync_sender: Option<Sender<usize>>,
    player_status: Option<PlayerStatus>,
    streamer_elements: Mutex<Vec<MixerStreamerElement>>,
    // we need also to add (or remove from ) to the mixer before it
    // starts playing, this is to avoid having to duplicate methods and data
    // MixerStreamerElement is immutable
}

// We need to move the Mixer when player starts playing, so this struct will hold the shared data that will be used
// to change the stream after that point. To avoid having duplicate functions, all the functions will be exposed
// through MixerHandleTrait, regardless is it Mixer playing yet or not
#[derive(Clone)]
pub struct MixerHandle {
    // Shared state so MixerHandle can access channels after Mixer is moved.
    shared: Arc<Mutex<MixerShared>>,
    // Tracks samples mixed so far; new channels start their index here to avoid
    // stalling channels that are already ahead.
    play_position: Arc<AtomicUsize>,
    // Transport control of the whole mixer; MixerHandleTrait delegates to it.
    control: ControlHandle,
}

// all the user operations on Mixer are defined here
pub trait MixerHandleTrait: ControlHandleTrait {
    fn add(
        &self,
        streamer: Box<dyn Streamer>,
        weight: u32,
        auto_seek: bool,
    ) -> Result<(), StreamErr>;
    fn schedule_add(
        &self,
        streamer: Box<dyn Streamer>,
        weight: u32,
        when: Duration,
    ) -> Result<(), StreamErr>;
    fn stop_channel(&self, ch_no: usize) -> Result<(), StreamErr>;
    fn set_weight(&self, ix: usize, weight: u32) -> Result<(), StreamErr>;
}

//this should keep all the required streamer elements
//most important, it keeps the position relative to the mixer
//and the relative position of the child
// for example if {pos:2, rel_pos:3}, this element is added to the mixer after 2s, and its rewinded to 3s
// the position is relative to the play time of the mixer (not the player)
// so if there was rewind , the position should be adjusted as well
struct MixerStreamerElement {
    streamer: Box<dyn Streamer>,
    pos: Duration,
    rel_pos: Duration,
    ix: usize, // still not sure if this is needed. The point is that we want to reuse the arrays
               // like the shared_bufs, once it is the Streamer is finished, and we rewind it should be played again
               // and the same slot reused.
}

impl MixerStreamerElement {
    fn get_copied(&self) -> Result<MixerStreamerElement, StreamErr> {
        let streamer = self.streamer.get_copy()?;
        let str_el = Self {
            streamer,
            pos: self.pos.clone(),
            rel_pos: self.rel_pos.clone(),
            ix: self.ix,
        };
        Ok(str_el)
    }
}

fn get_duration_from_children<'a>(
    streamers: impl Iterator<Item = &'a dyn Streamer>,
) -> Option<f64> {
    let mut max: Option<f64> = None;
    for s in streamers {
        let Some(d) = s.control_handle().get_duration() else {
            break;
        };
        max = Some(max.map_or(d, |m| m.max(d)));
    }
    max
}

impl Mixer {
    pub fn new(streamers: Vec<Box<dyn Streamer>>, weights: Vec<u32>) -> Self {
        // so far if i want another timing(not 0), it has to be done with the add, not in constructor
        if weights.len() != streamers.len() {
            panic!("weights and streamers must have the same length");
        }
        let weights = weights
            .into_iter()
            .map(|x| Arc::new(AtomicU32::new(x)))
            .collect();
        let duration = get_duration_from_children(streamers.iter().map(|s| s.as_ref()));
        // TODO this is initial duration, when adding new recalculate duration
        // also one important thing is that when we add into the future, it can't be
        // after the current duration, because mixer will stop playing then(all the buffer sources should be active)
        // so we need  a resrtiction on that
        let playing = Arc::new(AtomicBool::new(false));
        // TODO maybe we just need this in mod.rs, if not required remove it from shared mixer struct
        let (control, control_rx) = ControlHandle::new(duration, Arc::clone(&playing));
        let mut _streamers = streamers;
        let player_status = None;
        let streamer_elements: Vec<_> = _streamers
            .drain(..)
            .enumerate()
            .map(|(ix, streamer)| MixerStreamerElement {
                streamer,
                pos: Duration::from_millis(0),
                rel_pos: Duration::from_millis(0),
                ix,
            })
            .collect();
        Self {
            weights,
            stopped: Arc::new(AtomicBool::new(false)),
            command_tx: None,
            sync_sender: None,
            control_rx: Some(control_rx),
            handle: MixerHandle {
                shared: Arc::new(Mutex::new(MixerShared {
                    playing,
                    command_tx: None,
                    sync_sender: None,
                    player_status,
                    streamer_elements: Mutex::new(streamer_elements),
                })),
                play_position: Arc::new(AtomicUsize::new(0)),
                control,
            },
            normalize_gain: true,
            last_seek_position: Arc::new(AtomicU64::new(NO_SEEK)),
        }
    }

    /// Disables (`false`) or enables (`true`) 1/total_weight averaging.
    /// Set to `false` for crossfade mixing so complementary fade gains sum
    /// to unity instead of being halved.
    pub fn set_normalize_gain(&mut self, normalize: bool) {
        self.normalize_gain = normalize;
    }

    /// Returns a `MixerHandle` that can be used to add/remove channels after
    /// the `Mixer` has been moved into a player and playback has started.
    pub fn handle(&self) -> MixerHandle {
        self.handle.clone()
    }
}

impl ControlHandleTrait for MixerHandle {
    fn paused_flag(&self) -> Arc<AtomicBool> {
        self.control.paused_flag()
    }

    fn finished_flag(&self) -> Arc<AtomicBool> {
        self.control.finished_flag()
    }

    fn stopped_flag(&self) -> Arc<AtomicBool> {
        self.control.stopped_flag()
    }

    fn pause(&self) -> Result<(), StreamErr> {
        self.control.pause()
    }

    fn resume(&self) -> Result<(), StreamErr> {
        self.control.resume()
    }

    fn is_paused(&self) -> bool {
        self.control.is_paused()
    }

    fn stop(&self) -> Result<(), StreamErr> {
        self.control.stop()
    }

    fn seek(&self, time: f64) -> Result<(), StreamErr> {
        self.control.seek(time)
    }

    fn rewind(&self) -> Result<(), StreamErr> {
        self.control.rewind()
    }

    fn add_gain_function(
        &self,
        function: Arc<dyn Fn(usize) -> f32 + Send + Sync>,
    ) -> Result<(), StreamErr> {
        self.control.add_gain_function(function)
    }

    fn remove_gain_function(&self) -> Result<(), StreamErr> {
        self.control.remove_gain_function()
    }

    fn get_duration(&self) -> Option<f64> {
        self.control.get_duration()
    }
}

impl MixerHandleTrait for MixerHandle {
    fn add(
        &self,
        streamer: Box<dyn Streamer>,
        weight: u32,
        auto_seek: bool,
    ) -> Result<(), StreamErr> {
        let shared = self.shared.lock().unwrap();
        if shared.playing.load(Relaxed) {
            if let Some(cmd_tx) = &shared.command_tx {
                let respawned_streamer = streamer.get_copy()?;
                cmd_tx
                    .send(MixerCommand::AddChild(respawned_streamer, weight, true))
                    .unwrap_or(());
                Ok(())
            } else {
                Err(StreamErr::UnknownError)
            }
        } else {
            // if it is not yet playing, position is 0
            let mut st_el = shared.streamer_elements.lock().unwrap();
            let streamer_el = MixerStreamerElement {
                streamer,
                pos: Duration::new(0, 0),
                rel_pos: Duration::new(0, 0),
                ix: st_el.len(),
            };
            st_el.push(streamer_el);
            Ok(())
        }
    }

    fn schedule_add(
        &self,
        streamer: Box<dyn Streamer>,
        weight: u32,
        when: Duration,
    ) -> Result<(), StreamErr> {
        //TODO this will add to the streamer_elements_mut, but will not call add, instead that will be scheduled
        //the question is should that be scheduled in "mixer media time" or "player absolute time"
        //for the time being let it be mixer time(media time)
        let shared = self.shared.lock().unwrap();
        if shared.playing.load(Relaxed) {
            if let Some(cmd_tx) = &shared.command_tx {
                cmd_tx
                    .send(MixerCommand::ScheduleAddChild(streamer, weight, when))
                    .unwrap_or(());
                Ok(())
            } else {
                Err(StreamErr::UnknownError)
            }
        } else {
            let mut st_el = shared.streamer_elements.lock().unwrap();
            let streamer_el = MixerStreamerElement {
                streamer,
                pos: when,
                rel_pos: Duration::new(0, 0),
                ix: st_el.len(),
            };
            st_el.push(streamer_el);
            Ok(())
        }
    }

    fn stop_channel(&self, ch_no: usize) -> Result<(), StreamErr> {
        let shared = self.shared.lock().unwrap();
        if shared.playing.load(Relaxed) {
            if let Some(tx) = &shared.command_tx {
                tx.send(MixerCommand::Stop(ch_no)).unwrap_or(());
                Ok(())
            } else {
                Err(StreamErr::UnknownError)
            }
        } else {
            Err(StreamErr::AlreadyPlaying)
        }
    }

    fn set_weight(&self, ix: usize, weight: u32) -> Result<(), StreamErr> {
        let shared = self.shared.lock().unwrap();
        if let (Some(el)) = shared.weights.lock().unwrap().get(ix) {
            el.store(weight, Relaxed);
            Ok(())
        } else {
            Err(StreamErr::InvalidIndex)
        }
    }
}

impl MixerHandle {
    pub(crate) fn add_stop_others(
        &self,
        streamer: Box<dyn Streamer>,
        weight: u32,
        auto_seek: bool,
    ) {
        // TODO do we still need this??
        // this is for now only for playlist. When the seek command in playlist discovers it should seek
        // outside the bounds of current streamer (that are live in mixer)
        // instead of stopping and re-creating the mixer again, it will just add a new streamer and stop the existing ones
        self.add(streamer, weight, auto_seek)
            .expect("TODO: panic message");
        let shared = self.shared.lock().unwrap();
        if let Some(tx) = &shared.command_tx {
            tx.send(MixerCommand::StopAllButLast).unwrap_or(());
        }
    }
}

impl Streamer for Mixer {
    fn play(
        &mut self,
        // output_info: DeviceOutputInfo,
        player_status: PlayerStatus,
        sender: SyncSender<Vec<f32>>,
    ) -> JoinHandle<Result<(), StreamErr>> {
        let (sync_sender, sync_receiver) = bounded::<usize>(8);
        let (cmd_tx, cmd_rx) = bounded::<MixerCommand>(4);
        let cmd_tx_clone = cmd_tx.clone();
        self.command_tx = Some(cmd_tx);
        self.sync_sender = Some(sync_sender.clone());

        // Publish channels to the shared state so MixerHandle can use them.
        // player_status and stream_notifier must be published too: without them
        // MixerHandle::add's guard never matches and it silently drops the streamer.
        let arc_shared = Arc::clone(&self.handle.shared);
        let mut shared = arc_shared.lock().unwrap();
        let mut streamer_elements = {
            shared.command_tx = self.command_tx.clone();
            shared.sync_sender = self.sync_sender.clone();
            shared.player_status = Some(player_status.clone());
            &shared.streamer_elements
        };
        shared.playing.store(true, Relaxed);

        // These Vecs are owned exclusively by the mixing thread. The Add command
        // arm appends to them directly — no locking required.
        let mut indices: Vec<Arc<AtomicUsize>> = Vec::new();
        let mut shared_bufs: Vec<Option<Arc<Mutex<VecDeque<f32>>>>> = Vec::new(); // Option is for memory reclaim when streamer is finished
        let mut finished_flags: Vec<Arc<AtomicBool>> = Vec::new();
        let mut weights: Vec<Arc<AtomicU32>> = Vec::new();
        let mut children_control: Vec<ControlHandle> = Vec::new();

        let relative_player_zero_time_samples = player_status.elapsed_samples.clone();
        let media_offset_sample: Arc<AtomicU64> = Arc::new(AtomicU64::new(0));
        //probably this doesn't need to be atomic, and also, it should be negative or positive
        // so these are going to be mutexes
        // we need to schedule in absolute time.  Media offset sample will be modified of fwd/rewind
        // TODO probably this needs to reset on pause/resume, but think one more time

        // we need to measure positions against player elapsed samples, the callbacks will be in absoulute play time
        // TODO: streamer elements chould have been added or scheduled before we even started the play
        // play just the ready streamers, and schedule everything else
        // TODO: more general, create a function that will taker an offset_time (that will be used in rewind)
        // and then go through streamer elements, filter out the ones that already passed (media time + offset)
        // will be greater then their start_time+duration, then select the ones that should be played after the rewind
        // and forward to the position of streamers for child streamers
        // the rest that are not to be played yet, schedule
        // TODO in case it wasn't yet started, there is nothing to be done
        // but if rewind, for this we need to stop all the receiving, stop the child streamers
        // and start from the scratch, with the offset to rewind each child
        {
            for (sref, w) in streamer_elements
                .lock()
                .unwrap()
                .iter()
                .zip(self.weights.iter())
            {
                let player_status_clone = player_status.clone();

                play_child(
                    sync_sender.clone(),
                    &mut indices,
                    &mut shared_bufs,
                    &mut finished_flags,
                    &mut weights,
                    &mut children_control,
                    sref,
                    w,
                    player_status_clone,
                );
            }
        }

        // let streamer_elements_mut = Arc::new(streamer_elements);

        let finished = self.handle.control.finished_flag();
        let stopped = Arc::clone(&self.stopped);
        let paused = self.handle.control.paused_flag();
        let control_rx = self.control_rx.take();
        let play_position = Arc::clone(&self.handle.play_position);

        let normalize_gain = self.normalize_gain;

        let shared_clone = Arc::clone(&self.handle.shared);
        thread::spawn(move || -> Result<(), StreamErr> {
            let control_rx = control_rx.ok_or(StreamErr::AlreadyPlaying)?;
            let mut prev_index = 0usize;

            'mix: loop {
                // Honor pause by parking the mixing thread. While parked we stop
                // draining `sync_receiver`, so backpressure propagates to the
                // children (their bounded inner channels fill and they block) —
                // no unbounded buffering. Transport control stays responsive.
                while paused.load(Acquire) {
                    if let Ok(cmd) = control_rx.try_recv() {
                        if apply_to_children(cmd, &children_control, &stopped) {
                            break 'mix;
                        }
                    }
                    thread::sleep(std::time::Duration::from_millis(10));
                }

                select! {
                    recv(sync_receiver) -> _ => {
                        if stopped.load(Acquire) {
                            break;
                        }

                        let len = indices.len();
                        let mut min_index = usize::MAX;
                        for j in 0..len {
                            if finished_flags[j].load(Acquire) {
                                if shared_bufs[j].is_some(){
                                    shared_bufs[j].take(); //reclaim memory
                                }
                                continue;
                            }
                            min_index = min_index.min(indices[j].load(Acquire));
                        }

                        if min_index == usize::MAX {
                            break; // all channels finished
                        }

                        let v_size = min_index.saturating_sub(prev_index);
                        if v_size > 0 {
                            prev_index = min_index;
                            play_position.store(prev_index, Relaxed);

                            let total_weight: u32 = weights.iter()
                                .enumerate()
                                .filter(|(j, _)| !finished_flags[*j].load(Relaxed))
                                .map(|(_, w)| w.load(Relaxed))
                                .sum();
                            let koef = if !normalize_gain {
                                1.0
                            } else if total_weight > 0 {
                                1.0 / total_weight as f32
                            } else {
                                0.0
                            };

                            let mut output_data = vec![0.0f32; v_size];
                            for (j, slot) in shared_bufs.iter().enumerate(){
                                if finished_flags[j].load(Relaxed) {
                                    continue;
                                }
                                let Some(buf) = slot else { continue };
                                let mut buf = buf.lock().unwrap();
                                let available = buf.len().min(v_size);
                                if available == 0 {
                                    continue;
                                }
                                let weight = weights[j].load(Relaxed) as f32;
                                for (out, s) in output_data.iter_mut().zip(buf.drain(..available)) {
                                    *out += s * weight * koef;
                                }
                            }
                            sender.send(output_data).map_err(|_| StreamErr::SendError)?;
                        }
                    }
                    recv(cmd_rx) -> command => {
                        let Ok(cmd) = command else { continue; };
                        match cmd {
                            MixerCommand::Stop(ch_no) => {
                                if let Some(flag) = finished_flags.get(ch_no) {
                                    flag.store(true, Relaxed);
                                    shared_bufs[ch_no].take(); // reclaim buffer memory
                                    //TODO maybe remove this to keep it simple
                                    // only keep it if the memory use is not rising significantly
                                }
                            }
                            MixerCommand::AddChild(streamer, weight, add_to_vector) =>{
                                let when = player_status.get_relative_play_time(relative_player_zero_time_samples.load(Relaxed),false);
                                 let mut shared = shared_clone.lock().unwrap();
                                 let mut st_el = shared.streamer_elements.lock().unwrap();
                                 let streamer_el= MixerStreamerElement{
                                        streamer,
                                        pos: when ,
                                        rel_pos: Duration::new(0,0),
                                        ix: st_el.len(),
                                    };
                                 play_child(
                                    sync_sender.clone(),
                                    &mut indices,
                                    &mut shared_bufs,
                                    &mut finished_flags,
                                    &mut weights,
                                    &mut children_control,
                                    &streamer_el,
                                    &Arc::new(AtomicU32::new(weight)),
                                    player_status.clone(),
                                );
                                if add_to_vector{
                                    st_el.push(streamer_el);
                                }

                            }
                            MixerCommand::ScheduleAddChild(streamer,weight,when)=>{
                                 let mut shared = shared_clone.lock().unwrap();
                                 let mut st_el = shared.streamer_elements.lock().unwrap();
                                let _c = cmd_tx_clone.clone();
                                let _s = streamer.get_copy().unwrap();
                                let cb: Box<dyn Fn()+Send> = Box::new(move||{
                                    if let Ok(str_respawned)=streamer.get_copy(){
                                    let _= _c.send(MixerCommand::AddChild(str_respawned,weight,false));
                                    }
                                });
                                let schedule_when :Duration =player_status.adjust_duration_to_player_time(relative_player_zero_time_samples.load(Relaxed),&when); // this converts media time to player time
                                let _ = add_callback(schedule_when,cb, false);
                                let streamer_el= MixerStreamerElement{
                                    streamer:_s,
                                    pos: when ,
                                    rel_pos: Duration::new(0,0),
                                    ix: st_el.len(),
                                };
                                st_el.push(streamer_el);

                            }
                            MixerCommand::StopAllButLast =>{
                                let len = finished_flags.len();
                                for (i,f) in finished_flags.iter().enumerate(){
                                    if i!=len-1{
                                        f.store(true,Relaxed);
                                    }
                                }
                            }
                            MixerCommand::SeekChild(child_no, time) =>{} //this should add offset to child in addition to seek
                            MixerCommand::RewindChild(child_no) => {} //also this should have its offset changed (so when the rewind of the whole mixer comes, this rewind is honored)
                        MixerCommand::Pause(_) => {}}
                    }
                    recv(control_rx) -> command => {
                        if let Ok(cmd) = command {
                            if apply_to_children(cmd, &children_control, &stopped) {
                                // only stop command returns true
                                break;
                            }
                        }
                    }
                }
            }

            finished.store(true, Release);
            Ok(())
        })
    }

    fn control_handle(&self) -> ControlHandle {
        self.handle.control.clone()
    }

    fn get_copy(&self) -> Result<Box<dyn Streamer>, StreamErr> {
        let ms = self.handle.shared.lock().unwrap();
        let streamer_elements = ms.streamer_elements.lock().unwrap();
        let mut new_streamer_elements: Vec<MixerStreamerElement> = Vec::new();
        for s in streamer_elements.iter() {
            let _s = s.get_copied()?;
            new_streamer_elements.push(_s);
        }
        let duration =
            get_duration_from_children(new_streamer_elements.iter().map(|s| s.streamer.as_ref()));
        let (control, control_rx) = ControlHandle::new(duration, Arc::new(AtomicBool::new(false)));
        let s = Self {
            weights: self
                .weights
                .iter()
                .map(|w| Arc::new(AtomicU32::new(w.load(Relaxed))))
                .collect(),
            stopped: Arc::new(AtomicBool::new(false)),
            command_tx: None,
            sync_sender: None,
            control_rx: Some(control_rx),
            handle: MixerHandle {
                shared: Arc::new(Mutex::new(MixerShared {
                    playing: Arc::new(AtomicBool::new(false)),
                    command_tx: None,
                    sync_sender: None,
                    player_status: None,
                    streamer_elements: Mutex::new(new_streamer_elements),
                })),
                play_position: Arc::new(AtomicUsize::new(0)),
                control,
            },
            normalize_gain: true,
            last_seek_position: Arc::new(AtomicU64::new(NO_SEEK)),
        };

        Ok(Box::new(s))
    }
}
