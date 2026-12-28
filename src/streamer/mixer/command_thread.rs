use crate::stream_player::PlayerStatus;
use crate::streamer::mixer::child_channel::{ChildChannel, play_child};
use crate::streamer::mixer::{MixerCommand, MixerShared, MixerStreamerElement};
use crate::streamer::{ControlCommand, ControlHandle, ControlHandleTrait, StreamErr, add_callback};
use crossbeam_channel::{Receiver, Sender, select};
use std::sync::atomic::Ordering::{Acquire, Relaxed};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64};
use std::sync::{Arc, Mutex};
use std::thread;
use std::thread::JoinHandle;
use std::time::Duration;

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

pub fn start_command_thread(
    player_status: PlayerStatus,
    stopped: Arc<AtomicBool>,
    paused: Arc<AtomicBool>,
    finished: Arc<AtomicBool>,
    control_command_rx: Receiver<ControlCommand>,
    mixer_command_rx: Receiver<MixerCommand>,
    mixer_command_tx: Sender<MixerCommand>,
    children_control: Arc<Mutex<Vec<ControlHandle>>>,
    shared_clone: Arc<Mutex<MixerShared>>,
    sync_sender: Sender<usize>,
    new_child_tx: Sender<ChildChannel>,
    play_position: Arc<AtomicU64>, //when adding a new child channel, other channels already have a counter to compare
                                   //we start from existing minimum count so the other threads don't wait
                                   //set as play_position in mixer_thread
) -> JoinHandle<Result<(), StreamErr>> {
    thread::spawn(move || -> Result<(), StreamErr> {
        loop {
            if stopped.load(Acquire) || finished.load(Acquire) {
                // TODO check is finished same as stopped. For example if its finished,
                // we can wait for a command to restart the mixer, or replace it with new children
                return Ok(());
            }
            while paused.load(Acquire) {
                thread::sleep(std::time::Duration::from_millis(10));
                //TODO use thread::park or Condvar here
                //also don't forget to pause children control
            }
            select! {
                    recv(mixer_command_rx) -> mixer_command =>{
                        let Ok(cmd) = mixer_command else{continue;};
                        match cmd {
                            MixerCommand::AddChild(streamer, weight, add_to_vector) =>{
                                let w = Arc::new(AtomicU32::new(weight));
                                let relative_player_zero_time_samples = player_status.elapsed_samples.clone();
                                    let when = player_status.get_relative_play_time(relative_player_zero_time_samples.load(Relaxed),false);
                                     let shared = shared_clone.lock().unwrap();
                                     let mut st_el = shared.streamer_elements.lock().unwrap();
                                     let streamer_el= MixerStreamerElement{
                                            streamer,
                                            pos: when ,
                                            rel_pos: Duration::new(0,0),
                                            ix: st_el.len(),
                                        };
                                     let (c,ch) = play_child(
                                        sync_sender.clone(),
                                        &streamer_el,
                                        &w,
                                        player_status.clone(),
                                        play_position.load(Relaxed),
                                        st_el.len(),
                                    );
                                     new_child_tx.send(c).unwrap_err();
                                     children_control.lock().unwrap().push(ch);
                                     shared.weights.lock().unwrap().push(w);

                                    if add_to_vector{
                                        st_el.push(streamer_el);
                                    }
                                }
                            MixerCommand::ScheduleAddChild(streamer,weight,when)=>{
                                 let mut shared = shared_clone.lock().unwrap();
                                 let mut st_el = shared.streamer_elements.lock().unwrap();
                                 let _c = mixer_command_tx.clone();
                                 let _s = streamer.get_copy().unwrap();
                                 let cb: Box<dyn Fn()+Send> = Box::new(move||{
                                    if let Ok(str_respawned)=streamer.get_copy(){
                                    let _= _c.send(MixerCommand::AddChild(str_respawned,weight,false));
                                    }
                                });
                                let relative_player_zero_time_samples = player_status.elapsed_samples.clone();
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
                        }
                    }
                    recv(control_command_rx) -> control_command =>{
                        if let Ok(cmd) = control_command {
                                if apply_to_children(cmd, &children_control.lock().unwrap(), &stopped) {
                                    // only stop command returns true
                                    return Ok(());
                                }
                            }
                }
            }
        }
    })
}
