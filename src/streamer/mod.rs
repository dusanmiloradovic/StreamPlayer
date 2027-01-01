use crate::stream_player::PlayerStatus;
use crossbeam_channel::{Sender, bounded};
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::sync::mpsc::{Receiver, SyncSender};
use std::sync::{Arc, LazyLock, Mutex};
use std::thread;
use std::thread::JoinHandle;
use std::time::Duration;
use symphonia::core::codecs::CodecParameters;

pub mod mixer;
pub mod playlist;
pub mod single;
pub mod utils;
mod media_time;

pub(crate) const NO_SEEK: u64 = u64::MAX;

#[derive(Debug)]
pub enum StreamErr {
    NoSampleRate,
    UnsupportedFormat,
    NoAudioTrack,
    NoOutputDevice,
    UnsupportedChannelCount,
    UnsupportedCodec,
    UnknownError,
    QueryOutputDeviceError,
    NoDeviceConfigForChannelCount,
    ResamplingError,
    OutputStreamError,
    SendError,
    CommandChannelFull,
    AlreadyPlaying,
    NotPlaying,
    InputInfoError,
    ProbeError,
    SeekError,
    StreamerFinished,
    SeekNotSupported,
    InvalidIndex,
}

pub struct StreamerCallbackShared {
    callback_register: Mutex<Option<SyncSender<u64>>>,
    pending_callbacks: Mutex<HashMap<Duration, Box<dyn Fn() + Send>>>,
    callbacks: Mutex<HashMap<u64, Box<dyn Fn() + Send>>>, //once the streamer starts playing it sends the sample rate, so duration can be calculated
    device_output_info: Mutex<Option<DeviceOutputInfo>>, // comes from device, used to convert Duration to number of samples
    re_entrant_map: Mutex<HashMap<u64, bool>>, // if re-entrant is false, don't put it back when its done
    pending_re_entrant_map: Mutex<HashMap<Duration, bool>>,
}

#[derive(Debug)]
pub enum StreamerAddError {
    NoSampleRate,
}

impl Default for StreamerCallbackShared {
    fn default() -> Self {
        Self::new()
    }
}

/*
Callbacs are based on the play time, not on media time.
If the user initiates Seek FW or BW, that will not affect the timing (it is still based on the play time , more precise player play time)
 */

// TODO Add the flag to distinguish the callbacks as system and user
// so all the system callbacks can be removed when required

impl StreamerCallbackShared {
    fn convert_duration_to_samples(&self, d: Duration) -> u64 {
        let do_info = self.device_output_info.lock().unwrap();
        if do_info.is_none() {
            return 0;
        }
        let device_output_info = do_info.unwrap();
        (d.as_secs_f64()
            * device_output_info.sample_rate as f64
            * device_output_info.channels as f64) as u64
    }
    pub fn new() -> Self {
        Self {
            pending_callbacks: Mutex::new(HashMap::new()),
            callbacks: Mutex::new(HashMap::new()),
            device_output_info: Mutex::new(None),
            callback_register: Mutex::new(None),
            re_entrant_map: Mutex::new(HashMap::new()),
            pending_re_entrant_map: Mutex::new(HashMap::new()),
        }
    }
    pub fn add_callback(
        &self,
        after: Duration,
        callback: Box<dyn Fn() + Send>,
        re_entrant: bool,
    ) -> Result<(), StreamerAddError> {
        let cbr = self.callback_register.lock().unwrap();
        match &*cbr {
            None => {
                let mut pending_callbacks = self.pending_callbacks.lock().unwrap();
                pending_callbacks.insert(after, callback);
                self.pending_re_entrant_map
                    .lock()
                    .unwrap()
                    .insert(after, re_entrant);
            }
            Some(cr) => {
                let mut callbacks = self.callbacks.lock().unwrap();
                let samples_duration = self.convert_duration_to_samples(after);
                callbacks.insert(samples_duration, callback);
                // when there is callback register, there is output info as well (set at streamer), so we can calculate no of samples
                self.re_entrant_map
                    .lock()
                    .unwrap()
                    .insert(samples_duration, re_entrant);
                cr.send(samples_duration).unwrap(); //TODO handle this
            }
        }
        Ok(())
    }
    pub fn remove_callback(&self, after: Duration) -> Option<(Box<dyn Fn() + Send>, bool)> {
        let cbr = self.callback_register.lock().unwrap();
        match &*cbr {
            None => {
                if let Some(pc) = self.pending_callbacks.lock().unwrap().remove(&after) {
                    let re_entrant = {
                        if let Some(p) = self.pending_re_entrant_map.lock().unwrap().remove(&after)
                        {
                            p
                        } else {
                            false
                        }
                    };
                    Some((pc, re_entrant))
                } else {
                    None
                }
            }
            Some(_) => {
                let samples_duration = self.convert_duration_to_samples(after);
                if let Some(pc) = self.callbacks.lock().unwrap().remove(&samples_duration) {
                    let re_entrant = {
                        if let Some(p) = self
                            .re_entrant_map
                            .lock()
                            .unwrap()
                            .remove(&samples_duration)
                        {
                            p
                        } else {
                            false
                        }
                    };
                    Some((pc, re_entrant))
                } else {
                    None
                }
            }
        }
    }
    pub fn set_callback_receiver(
        &self,
        cr: Receiver<Callback>,
        callback_register: SyncSender<u64>,
        device_output_info: DeviceOutputInfo,
    ) {
        *self.device_output_info.lock().unwrap() = Some(device_output_info);
        {
            let mut pcl = self.pending_callbacks.lock().unwrap();
            let mut callbacks = self.callbacks.lock().unwrap();
            for (key, val) in pcl.drain() {
                let samples_duration = self.convert_duration_to_samples(key);
                callbacks.insert(samples_duration, val);
                callback_register.send(samples_duration).unwrap();
            }
            let mut pre = self.pending_re_entrant_map.lock().unwrap();
            let mut re = self.re_entrant_map.lock().unwrap();
            for (key, val) in pre.drain() {
                let samples_duration = self.convert_duration_to_samples(key);
                re.insert(samples_duration, val);
            }
        }
        *self.callback_register.lock().unwrap() = Some(callback_register);

        thread::spawn(move || {
            // captures only `cr`; references SHARED directly
            loop {
                let cbr = cr.recv();
                {
                    match cbr {
                        Ok(Callback::CbOnSample(cb_time)) => {
                            let cb = CALLBACK_SHARED.callbacks.lock().unwrap().remove(&cb_time);
                            let mut rel = CALLBACK_SHARED.re_entrant_map.lock().unwrap();
                            let re_entrant = rel.get(&cb_time);
                            if let Some(cb) = cb {
                                cb();
                                if let Some(re_entrant) = re_entrant {
                                    if *re_entrant {
                                        CALLBACK_SHARED
                                            .callbacks
                                            .lock()
                                            .unwrap()
                                            .insert(cb_time, cb);
                                    } else {
                                        rel.remove_entry(&cb_time);
                                    }
                                }
                            }
                        }
                        Err(_) => {
                            break;
                        } //TODO analyze when this can happen and how to handle error
                    }
                }
            }
        });
    }
    pub fn re_schedule(&self, old: Duration, new: Duration) {
        /*
               TODO
               Normally when the seek passes the time for callback, it will NOT be executed
               This is the problem for cross-fade playlist, and if re-scheduled part was missed, it will break the playlist loop
               We will manage to handle the position of the samples (that is used for gain function) internally in playlist,
               So the only thing to deal is the scheduler
        */
        if let Some((callback, re_entrant)) = self.remove_callback(old) {
            self.add_callback(new, callback, re_entrant)
                .expect("TODO: panic message");
        }
    }
}

static CALLBACK_SHARED: LazyLock<StreamerCallbackShared> =
    LazyLock::new(|| StreamerCallbackShared::new());

pub(crate) fn callback_shared() -> &'static StreamerCallbackShared {
    &CALLBACK_SHARED
}

pub fn add_callback(
    after: Duration,
    callback: Box<dyn Fn() + Send>,
    re_entrant: bool,
) -> Result<(), StreamerAddError> {
    CALLBACK_SHARED.add_callback(after, callback, re_entrant)
}

pub fn remove_callback(after: Duration) -> Option<(Box<dyn Fn() + Send>, bool)> {
    CALLBACK_SHARED.remove_callback(after)
}

pub fn remove_all_callbacks() {
    // TODO this will remove ALL the callbacks, we need a separate function that remove just all the system callbacks
    let mut mg1 = CALLBACK_SHARED.pending_callbacks.lock().unwrap();
    mg1.clear();
    let mut mg2 = CALLBACK_SHARED.callbacks.lock().unwrap();
    mg2.clear();
    let mut mg3 = CALLBACK_SHARED.re_entrant_map.lock().unwrap();
    mg3.clear();
    let mut mg4 = CALLBACK_SHARED.pending_re_entrant_map.lock().unwrap();
    mg4.clear();
}

pub enum ControlCommand {
    Stop,
    Seek(Duration),
    Rewind,
    AddGainFunction(Arc<dyn Fn(usize) -> f32 + Send + Sync>),
    RemoveGainFunction,
}

#[derive(Clone)]
pub struct StreamerInputInfo {
    track_id: u32,
    pub(crate) channels: u16,
    pub(crate) sample_rate: u32,
    duration: Option<Duration>, // seconds, fractional part preserved
    codec_params: CodecParameters,
}

#[derive(Debug, Clone, Copy)]
pub struct DeviceOutputInfo {
    pub channels: u16,
    pub sample_rate: u32,
}

/// Transport-control surface shared by all streamer handles.
pub trait ControlHandleTrait {
    /// The shared pause flag, honored by the owning streamer's play loop.
    fn paused_flag(&self) -> Arc<AtomicBool>;
    fn finished_flag(&self) -> Arc<AtomicBool>;
    fn stopped_flag(&self) -> Arc<AtomicBool>;
    fn pause(&self) -> Result<(), StreamErr>;
    fn resume(&self) -> Result<(), StreamErr>;
    fn is_paused(&self) -> bool;
    fn stop(&self) -> Result<(), StreamErr>;
    fn seek(&self, time: Duration) -> Result<(), StreamErr>;
    fn rewind(&self) -> Result<(), StreamErr>;
    fn add_gain_function(
        &self,
        function: Arc<dyn Fn(usize) -> f32 + Send + Sync>,
    ) -> Result<(), StreamErr>;
    fn remove_gain_function(&self) -> Result<(), StreamErr>;
    fn get_duration(&self) -> Option<Duration>;
}

#[derive(Clone)]
pub struct ControlHandle {
    paused: Arc<AtomicBool>,
    finished: Arc<AtomicBool>, // blocking command sending if the holding streamer is finished
    stopped: Arc<AtomicBool>, // sending stop command may not clear all the resources in edge cases, this will stop child synchronously
    command_tx: Sender<ControlCommand>,
    duration: Arc<Mutex<Option<Duration>>>, //can be changed dynamically (like in mixer and playlist)
    stream_started: Arc<AtomicBool>,
}

impl ControlHandle {
    /// Creates a handle together with the receiver that the owning streamer's
    /// `play()` loop must drain.
    pub fn new(
        initial_duration: Option<Duration>,
        stream_started: Arc<AtomicBool>, //when the stream is not yet started, most of the commands will result in error (pause, stop, seek, etc)
    ) -> (ControlHandle, crossbeam_channel::Receiver<ControlCommand>) {
        let (command_tx, command_rx) = bounded(4);
        (
            ControlHandle {
                paused: Arc::new(AtomicBool::new(false)),
                finished: Arc::new(AtomicBool::new(false)),
                stopped: Arc::new(AtomicBool::new(false)),
                command_tx,
                duration: Arc::new(Mutex::new(initial_duration)),
                stream_started,
            },
            command_rx,
        )
    }

    fn send(&self, command: ControlCommand) -> Result<(), StreamErr> {
        if self.command_tx.is_full() {
            return Err(StreamErr::CommandChannelFull);
        }
        if self.finished.load(Relaxed) {
            return Err(StreamErr::StreamerFinished);
        }
        self.command_tx
            .send(command)
            .map_err(|_| StreamErr::SendError)
    }
}

impl ControlHandleTrait for ControlHandle {
    /// The shared pause flag, honored by the owning streamer's play loop.
    fn paused_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.paused)
    }

    fn finished_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.finished)
    }

    fn stopped_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stopped)
    }

    fn pause(&self) -> Result<(), StreamErr> {
        if !self.stream_started.load(Relaxed) {
            return Err(StreamErr::NotPlaying);
        }
        self.paused.store(true, Release);
        Ok(())
    }

    fn resume(&self) -> Result<(), StreamErr> {
        if !self.stream_started.load(Relaxed) {
            return Err(StreamErr::NotPlaying);
        }
        self.paused.store(false, Release);
        Ok(())
    }

    fn is_paused(&self) -> bool {
        self.paused.load(Acquire)
    }

    fn stop(&self) -> Result<(), StreamErr> {
        self.stopped.store(true, Relaxed);
        if !self.stream_started.load(Relaxed) {
            return Err(StreamErr::NotPlaying);
        }
        self.send(ControlCommand::Stop)
    }

    fn seek(&self, time: Duration) -> Result<(), StreamErr> {
        if !self.stream_started.load(Relaxed) {
            return Err(StreamErr::NotPlaying);
        }
        self.send(ControlCommand::Seek(time))
    }

    fn rewind(&self) -> Result<(), StreamErr> {
        if !self.stream_started.load(Relaxed) {
            return Err(StreamErr::NotPlaying);
        }
        self.send(ControlCommand::Rewind)
    }

    fn add_gain_function(
        &self,
        function: Arc<dyn Fn(usize) -> f32 + Send + Sync>,
    ) -> Result<(), StreamErr> {
        if !self.stream_started.load(Relaxed) {
            return Err(StreamErr::NotPlaying);
        }
        // Arc instead of Box since we can reuse the function between child streams
        self.send(ControlCommand::AddGainFunction(function))
    }

    fn remove_gain_function(&self) -> Result<(), StreamErr> {
        if !self.stream_started.load(Relaxed) {
            return Err(StreamErr::NotPlaying);
        }
        self.send(ControlCommand::RemoveGainFunction)
    }

    fn get_duration(&self) -> Option<Duration> {
        *self.duration.lock().unwrap()
    }
}

pub trait Streamer: Send {
    fn play(
        &mut self,
        //output_info: DeviceOutputInfo,
        player_status: PlayerStatus, // contains DeviceOutputInfo and also playing times arc atomics
        sender: SyncSender<Vec<f32>>,
    ) -> JoinHandle<Result<(), StreamErr>>;
    fn control_handle(&self) -> ControlHandle;
    fn get_copy(&self) -> Result<Box<dyn Streamer>, StreamErr>;
    // Once the streamer moves into the player it is not available anymore
    // We move only the main streamer into player
    // For child streamers, we keep the original version of stream instances intact, and move only copies
    // so we can do forward/rewind (means stop all the instances, get the new ones, etc...) in mixer and playlist
}

#[derive(Clone)]
pub enum Callback {
    CbOnSample(u64),
}
