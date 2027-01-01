mod child_channel;
mod command_thread;
mod mixer_thread;

use crate::stream_player::PlayerStatus;
use crate::streamer::mixer::child_channel::{ChildChannel, play_children};
use crate::streamer::mixer::command_thread::start_command_thread;
use crate::streamer::mixer::mixer_thread::start_mixer_thread;
use crate::streamer::{
    ControlCommand, ControlHandle, ControlHandleTrait, NO_SEEK, StreamErr, Streamer,
};
use core::time::Duration;
use crossbeam_channel::{Sender, bounded};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize};
use std::sync::mpsc::SyncSender;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

// TODO important
// command to add gain function to child
// function to filter out the MixerStreamerElements when play is called (also on rewind), so only
// active are played now (with the seek adjustment for children), and the future ones are scheduled
// seek and rewind , for that, or any new play, check do we have to reset all the channels, or we can deactivate them
enum MixerCommand {
    // Implement just the basic child control manipulation
    // It complicates things significantly without any reason
    //(for example, if I rewind the child only), and then rewind the whole mixer
    // what will happen??
    // TODO find a way to access child control directly
    //
    // stop the nth channel
    // Stop(usize),
    // StopAllButLast, //internal command, see is it required
    // SeekChild(usize, Duration),
    // RewindChild(usize),
    // Pause(usize), // I need this even though it can be paused without a command to store the commands in case of rewind(so they need to be replayed)
    //TODO think about pausing, the issue is if its rewinded, and we pause, the question is what next
    //I maybe just unpause if its rewinded, and thats it.
    AddChild(Box<dyn Streamer>, u32, bool), // should we add to the list or not, if we schedule, we add to the list beforehand
    ScheduleAddChild(Box<dyn Streamer>, u32, Duration),
}

// I am keeping the streamers below in the struct intact, and before playing I am respawing. We don't need to keep a separate list of Streamers like we are doing now in playlist.rs
// We will get the streamers by index from the vector when required
pub struct Mixer {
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
    weights: Mutex<Vec<Arc<AtomicU32>>>,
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
) -> Option<Duration> {
    let mut max: Option<Duration> = None;
    for s in streamers {
        let Some(d) = s.control_handle().get_duration() else {
            return None; // if any of children doesn't have the duration, the duration of mixer is also undefined(and can't be seeked and rewinded)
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
        let _weights = weights
            .into_iter()
            .map(|x| Arc::new(AtomicU32::new(x)))
            .collect();
        let weights = Mutex::new(_weights);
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
                    weights,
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

    fn seek(&self, time: Duration) -> Result<(), StreamErr> {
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

    fn get_duration(&self) -> Option<Duration> {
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

    fn set_weight(&self, ix: usize, weight: u32) -> Result<(), StreamErr> {
        let shared = self.shared.lock().unwrap();
        if let Some(el) = shared.weights.lock().unwrap().get(ix) {
            el.store(weight, Relaxed);
            Ok(())
        } else {
            Err(StreamErr::InvalidIndex)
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
        let temp_cmd_tx = cmd_tx.clone();
        self.command_tx = Some(cmd_tx);
        self.sync_sender = Some(sync_sender.clone());

        // Publish channels to the shared state so MixerHandle can use them.
        // player_status and stream_notifier must be published too: without them
        // MixerHandle::add's guard never matches and it silently drops the streamer.
        let arc_shared = Arc::clone(&self.handle.shared);
        let mut shared = arc_shared.lock().unwrap();

        let streamer_elements = {
            shared.command_tx = self.command_tx.clone();
            shared.sync_sender = self.sync_sender.clone();
            shared.player_status = Some(player_status.clone());
            &shared.streamer_elements
        };
        shared.playing.store(true, Relaxed);

        let (new_child_tx, new_child_rx) = bounded::<ChildChannel>(8);

        let relative_player_zero_time_samples = player_status.elapsed_samples.clone();
        let media_offset_sample: Arc<AtomicU64> = Arc::new(AtomicU64::new(0));

        let (children, children_control, future_commands) = match play_children(
            sync_sender.clone(),
            player_status.clone(),
            Duration::from_millis(0),
            arc_shared.clone(),
            cmd_tx_clone.clone(),
        ) {
            Ok(v) => v,
            Err(e) => return std::thread::spawn(|| Err(e)),
        };

        // let streamer_elements_mut = Arc::new(streamer_elements);

        let finished = self.handle.control.finished_flag();
        let stopped = Arc::clone(&self.stopped);
        let paused = self.handle.control.paused_flag();
        let play_position = Arc::clone(&self.handle.play_position);

        let normalize_gain = self.normalize_gain;

        let shared_clone = Arc::clone(&self.handle.shared);
        start_mixer_thread(
            children,
            sync_receiver,
            Arc::clone(&stopped),
            Arc::clone(&paused),
            new_child_rx,
            normalize_gain,
            sender,
            Arc::clone(&play_position),
        );
        let Some(control_rx) = self.control_rx.take() else {
            return std::thread::spawn(|| Err(StreamErr::AlreadyPlaying));
        };
        let command_thread = start_command_thread(
            player_status,
            Arc::clone(&stopped),
            Arc::clone(&paused),
            Arc::clone(&finished),
            control_rx,
            cmd_rx,
            cmd_tx_clone,
            children_control,
            shared_clone,
            sync_sender,
            new_child_tx,
            play_position,
        );
        for c in future_commands {
            if let Err(e) = temp_cmd_tx.send(c){
                break;
            }
        }
        command_thread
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
        let _weights = self
            .handle
            .shared
            .lock()
            .unwrap()
            .weights
            .lock()
            .unwrap()
            .iter()
            .map(|w| Arc::new(AtomicU32::new(w.load(Relaxed))))
            .collect();
        let weights = Mutex::new(_weights);
        let s = Self {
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
                    weights,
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
