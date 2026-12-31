use crate::streamer::StreamErr;
use crate::streamer::mixer::child_channel::ChildChannel;
use crossbeam_channel::Receiver;
use ringbuf::traits::{Consumer, Observer};
use std::sync::Arc;
use std::sync::atomic::Ordering::{Acquire, Relaxed};
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::mpsc::SyncSender;
use std::thread;
use std::thread::JoinHandle;

//TODO if one of the children receivers stalls, it blocks the entire processing thread
// (since it gets the minimum processed index)
// introduce the timer in the thread that will advance to the next minimum received
// and for stalled channels we will assume the 0s are received
// !!!another option instead of timer is to check is the capacity
// of the buffer filled, and if it is, forcefully move the index
// for that we need underrun count, so when the stream finally comes
// it is ignored for underrun count samples
// in both cases we need underrun count
pub fn start_mixer_thread(
    mut children: Vec<ChildChannel>,
    sync_receiver: Receiver<usize>,
    stopped: Arc<AtomicBool>,
    paused: Arc<AtomicBool>,
    new_child_rx: Receiver<ChildChannel>,
    normalize_gain: bool,
    sender: SyncSender<Vec<f32>>,
    play_position: Arc<AtomicUsize>,
) -> JoinHandle<Result<(), StreamErr>> {
    thread::spawn(move || -> Result<(), StreamErr> {
        let mut prev_index = 0usize;
        loop {
            if stopped.load(Acquire) {
                return Ok(());
            }
            while let Ok(c) = new_child_rx.try_recv() {
                children.push(c);
            }
            while paused.load(Acquire) {
                thread::sleep(std::time::Duration::from_millis(10));
                //TODO use thread::park or Condvar here
            }
            if let Ok(_) = sync_receiver.recv() {
                let mut min_index = usize::MAX;
                if let Some(ix) = children
                    .iter()
                    .filter(|c| !c.finished.load(Relaxed))
                    .map(|c| c.index.load(Relaxed))
                    .min()
                {
                    min_index = ix as usize;
                }
                let v_size = min_index.saturating_sub(prev_index);
                if v_size == 0 {
                    continue;
                }
                if v_size > 0 {
                    let mut processing_slices: Vec<Vec<f32>> = Vec::new();
                    let mut total_weight = 0;
                    let mut weights: Vec<u32> = Vec::new();
                    for c in &mut children {
                        if c.finished.load(Relaxed) {
                            continue;
                        }
                        let n = c.consumer.occupied_len().min(v_size);
                        let mut tmp = vec![0f32; n];
                        c.consumer.pop_slice(&mut tmp[..n]);
                        processing_slices.push(tmp);
                        total_weight += c.weight.load(Relaxed);
                        weights.push(c.weight.load(Relaxed));
                    }

                    // TODO this means we have to have some initial channels to play
                    if min_index == usize::MAX {
                        return Ok(());
                    }

                    prev_index = min_index;
                    play_position.store(prev_index, Relaxed);

                    let koef = if !normalize_gain {
                        1.0
                    } else if total_weight > 0 {
                        1.0 / total_weight as f32
                    } else {
                        0.0
                    };

                    let mut output_data = vec![0.0f32; v_size];
                    for j in 0..processing_slices.len() {
                        let buf = &mut processing_slices[j];
                        let available = buf.len().min(v_size);
                        if available == 0 {
                            continue;
                        }
                        let weight = weights[j] as f32;
                        for (out, s) in output_data.iter_mut().zip(buf.drain(..available)) {
                            *out += s * weight * koef;
                        }
                    }
                    sender.send(output_data).map_err(|_| StreamErr::SendError)?;
                } else {
                    println!("Error when receiving");
                    return Err(StreamErr::UnknownError);
                }
            }
        }
    })
}
