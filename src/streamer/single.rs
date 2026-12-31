use crate::streamer::{
    ControlCommand, ControlHandle, ControlHandleTrait, DeviceOutputInfo, NO_SEEK, StreamErr,
    Streamer, StreamerInputInfo,
};
use audioadapter_buffers::direct::InterleavedSlice;
use rubato::{Fft, FixedSync, Resampler};
use std::fs::File;
use std::io::ErrorKind::UnexpectedEof;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering::{Acquire, Relaxed};
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::mpsc::SyncSender;
use std::thread;
use std::thread::JoinHandle;
use std::time::Duration;
use symphonia::core::audio::SampleBuffer;
use symphonia::core::codecs::DecoderOptions;
use symphonia::core::errors::Error;
use symphonia::core::formats::{FormatOptions, SeekMode, SeekTo};

use crate::stream_player::PlayerStatus;
use symphonia::core::io::{MediaSource, MediaSourceStream};
use symphonia::core::meta::MetadataOptions;
use symphonia::core::probe::{Hint, ProbeResult};
use symphonia::core::units::Time;
// TODO important
// we have chosen the sample rate and number of channels to be same as the streamer, or set manually there
// if the number of channels is different than what we have there we need to insert samples (if the numnber
// of channels is less), or average them out and send, if the number of channels is higher
// Also the same as we have the gain function that operate on time, we need FFT functions that operate
// on frequency domain
const CHUNK_SIZE: usize = 1024;

pub trait MediaSourceFactory: Send + Sync {
    fn open(&self) -> std::io::Result<Box<dyn MediaSource>>;
}

// if we pass directly the media source, it will keep the file descriptor open
// and that will be a problemd for playlist
#[derive(Clone)]
pub enum StreamerSource {
    File(PathBuf),
    Http(String, Vec<(String, String)>),
    Custom(Arc<dyn MediaSourceFactory>),
}

fn get_media_source_from_stream_source(s: &StreamerSource) -> Box<dyn MediaSource> {
    if let StreamerSource::File(path) = s {
        Box::new(File::open(path).unwrap())
    } else if let StreamerSource::Http(url, headers) = s {
        panic!("Not implemented");
    } else if let StreamerSource::Custom(factory) = s {
        factory.open().unwrap()
    } else {
        panic!("Invalid streamer source");
    }
}

pub struct SingleStreamer {
    streamer_source: StreamerSource,
    mime_type: String,
    control: ControlHandle,
    command_rx: Option<crossbeam_channel::Receiver<ControlCommand>>,
    streamer_input_info: Option<StreamerInputInfo>,
    output_info: Option<DeviceOutputInfo>,
    last_seek_position: Arc<AtomicU64>,
}

// Free function to avoid borrow conflict between self.probe_result.format and other fields.
fn resample(
    resampler: &mut Option<Fft<f32>>,
    resampling_buffer: &mut Vec<f32>,
    sender: &SyncSender<Vec<f32>>,
    input_channels: u16,
    samples: &[f32],
    resampled_so_far: usize, // the gain function depends on the time (that is the number of samples already resampled)
    gain_function: &Option<Arc<dyn Fn(usize) -> f32 + Send>>,
) -> Result<usize, StreamErr> {
    let mut cnt = resampled_so_far; // in case of FWD or REWIND, this need to be adjusted (cause the gain functions depend on media time, not absolute sample count)
    if let Some(r) = resampler {
        resampling_buffer.extend_from_slice(samples);
        let samples_per_chunk = CHUNK_SIZE * input_channels as usize;
        let max_out_frames = r.output_frames_max();
        let mut outdata = vec![0.0f32; max_out_frames * input_channels as usize];
        let mut resampled_len = 0;

        while resampling_buffer.len() >= samples_per_chunk {
            let actual_out_frames = {
                let chunk = &resampling_buffer[..samples_per_chunk];
                let input_adapter =
                    InterleavedSlice::new(chunk, input_channels as usize, CHUNK_SIZE)
                        .map_err(|_| StreamErr::ResamplingError)?;
                let mut output_adapter = InterleavedSlice::new_mut(
                    &mut outdata,
                    input_channels as usize,
                    max_out_frames,
                )
                .map_err(|_| StreamErr::ResamplingError)?;
                r.process_into_buffer(&input_adapter, &mut output_adapter, None)
                    .map_err(|_| StreamErr::ResamplingError)?
                    .1
            };
            let resampled = &mut outdata[..actual_out_frames * input_channels as usize];
            if let Some(gf) = gain_function {
                for j in 0..resampled.len() {
                    let g = gf(cnt + j);
                    resampled[j] *= g;
                }
            }
            resampled_len += resampled.len();
            cnt += resampled.len();
            sender
                .send(resampled.to_vec())
                .map_err(|_| StreamErr::SendError)?;
            resampling_buffer.drain(..samples_per_chunk);
        }
        Ok(resampled_len)
    } else {
        let mut samples_copy = samples.to_vec();
        if let Some(gf) = gain_function {
            for j in 0..samples_copy.len() {
                let g = gf(cnt + j);
                samples_copy[j] *= g;
            }
        }
        sender
            .send(samples_copy)
            .map_err(|_| StreamErr::SendError)?;
        Ok(samples.len())
    }
}

fn get_probe(
    streamer_source: &StreamerSource,
    mime_type: &str,
) -> Result<(ProbeResult, bool), StreamErr> {
    let ms = get_media_source_from_stream_source(&streamer_source);
    let mss = MediaSourceStream::new(ms, Default::default());
    let seekable = mss.is_seekable();
    let mut hint = Hint::new();
    hint.mime_type(&mime_type);
    let meta_opts: MetadataOptions = Default::default();
    let fmt_opts: FormatOptions = Default::default();

    let probed = symphonia::default::get_probe()
        .format(&hint, mss, &fmt_opts, &meta_opts)
        .map_err(|_| StreamErr::UnsupportedFormat)?;
    Ok((probed, seekable))
}

fn get_input_info_from_probe(probed: &ProbeResult) -> Result<StreamerInputInfo, StreamErr> {
    let (track_id, sample_rate, channels, codec_params) = {
        let track = probed
            .format
            .default_track()
            .ok_or(StreamErr::NoAudioTrack)?;
        let id = track.id;
        let sr = track
            .codec_params
            .sample_rate
            .ok_or(StreamErr::NoSampleRate)?;
        let ch = track.codec_params.channels.unwrap().count() as u16;
        let cp = track.codec_params.clone();
        (id, sr, ch, cp)
    };
    let mut duration = None;
    if let (Some(tb), Some(n_frames)) = (codec_params.time_base, codec_params.n_frames) {
        let t = tb.calc_time(n_frames);
        duration = Some(Duration::from_secs_f64(t.seconds as f64 + t.frac));
    }
    Ok(StreamerInputInfo {
        track_id,
        channels,
        sample_rate,
        duration,
        codec_params,
    })
}

impl SingleStreamer {
    pub fn new(streamer_source: StreamerSource, mime_type: String) -> Result<Self, StreamErr> {
        let mut duration: Option<Duration> = None;
        let mut streamer_input_info = None;
        let _probed = get_probe(&streamer_source, &mime_type); //TODO does this introduce any delay? if so, maybe there should be a probe method option, to get the duration
        if let Ok((probe_result, _)) = _probed {
            let _input_info = get_input_info_from_probe(&probe_result);
            if let Ok(input_info) = _input_info {
                duration = input_info.duration;
                streamer_input_info = Some(input_info);
            }
        }
        let (control, command_rx) = ControlHandle::new(duration, Arc::new(AtomicBool::new(false)));
        Ok(Self {
            streamer_source,
            mime_type,
            control,
            command_rx: Some(command_rx),
            streamer_input_info,
            output_info: None,
            last_seek_position: Arc::new(AtomicU64::new(NO_SEEK)),
        })
    }
}

impl Streamer for SingleStreamer {
    fn play(
        &mut self,
        //output_info: DeviceOutputInfo,
        player_status: PlayerStatus,
        sender: SyncSender<Vec<f32>>,
    ) -> JoinHandle<Result<(), StreamErr>> {
        &self.control.stream_started.store(true, Relaxed);
        let output_info = player_status.device_output_info.clone();
        self.output_info = Some(output_info);
        let _probed = get_probe(&self.streamer_source, &self.mime_type);
        if _probed.is_err() {
            return thread::spawn(move || {
                return Err(StreamErr::ProbeError);
            });
        }
        let (probed, seekable) = _probed.unwrap();
        let _input_info = get_input_info_from_probe(&probed);
        let mut format = probed.format;
        if _input_info.is_err() {
            return thread::spawn(move || {
                return Err(StreamErr::InputInfoError);
            });
        }
        let ii = _input_info.unwrap();
        //TODO !!!compare also the channel count, and  interleave or drop channels if required
        let codec_params = ii.codec_params;
        let track_id = ii.track_id;
        let channels_size = ii.channels;

        let resampler = if output_info.sample_rate != ii.sample_rate {
            Fft::<f32>::new(
                ii.sample_rate as usize,
                output_info.sample_rate as usize,
                CHUNK_SIZE,
                2,
                output_info.channels as usize,
                FixedSync::Input,
            )
            .ok()
        } else {
            None
        };

        let cmd_rx = self.command_rx.take();

        let finished = self.control.finished_flag();
        let stopped = self.control.stopped_flag();
        let paused = self.control.paused_flag();
        let duration = self.control.get_duration();

        let last_seek_position = Arc::clone(&self.last_seek_position);
        let time_base = format
            .tracks()
            .iter()
            .find(|t| t.id == track_id)
            .and_then(|t| t.codec_params.time_base);
        thread::spawn(move || -> Result<(), StreamErr> {
            let cmd_rx = cmd_rx.ok_or(StreamErr::AlreadyPlaying)?;
            //let mut format = format.ok_or(StreamErr::AlreadyPlaying)?;
            let mut resampler = resampler;
            let mut resampling_buffer: Vec<f32> = Vec::new();
            let mut sample_buf = None;
            let dec_opts: DecoderOptions = Default::default();
            let mut decoder = symphonia::default::get_codecs()
                .make(&codec_params, &dec_opts)
                .map_err(|_| StreamErr::UnsupportedCodec)?;
            let mut gain_function: Option<Arc<dyn Fn(usize) -> f32 + Send>> = None;
            let mut resampled_len: usize = 0;
            let mut seek_pending = false;

            loop {
                if finished.load(Acquire) || stopped.load(Acquire) {
                    return Ok(());
                }
                while paused.load(Acquire) {
                    thread::sleep(std::time::Duration::from_millis(10));
                    if finished.load(Acquire) || stopped.load(Acquire) {
                        return Ok(());
                    }
                }

                match cmd_rx.try_recv() {
                    Ok(ControlCommand::Seek(time)) => {
                        if duration.is_none() || !seekable {
                            // TODO current version will support seek only on seekable streams, revisit later
                            return Err(StreamErr::SeekError);
                        }
                        let duration_ts = duration.unwrap();
                        // Back off a hair from the exact end: mp4's stts lookup uses a strict `>`
                        // and mp3 has no upper bound at all, so seeking to exactly `duration` runs
                        // off the end and surfaces as IoError(UnexpectedEof) rather than
                        // SeekError(OutOfRange). 50ms covers a frame plus encoder delay for every
                        // codec we enable.
                        const END_EPSILON: f64 = 0.05;
                        let target = time.as_secs_f64().clamp(0.0, (duration_ts.as_secs_f64() - END_EPSILON).max(0.0));
                        let to = SeekTo::Time {
                            time: Time::from(target),
                            track_id: Some(track_id),
                        };
                        match format.seek(SeekMode::Coarse, to) {
                            Ok(seeked) => {
                                decoder.reset();
                                resampling_buffer.clear();
                                if let Some(r) = resampler.as_mut() {
                                    r.reset();
                                }
                                resampled_len = 0;
                                let tb = format
                                    .tracks()
                                    .iter()
                                    .find(|t| t.id == seeked.track_id)
                                    .and_then(|t| t.codec_params.time_base);

                                if let Some(tb) = tb {
                                    let time = tb.calc_time(seeked.actual_ts); // Time { seconds, frac }
                                    let secs = time.seconds as f64 + time.frac;

                                    last_seek_position.store(
                                        seeked.actual_ts,
                                        std::sync::atomic::Ordering::Relaxed,
                                    );
                                    // last_seek_position.store(secs, std::sync::atomic::Ordering::Relaxed);
                                } else {
                                    return Err(StreamErr::SeekError);
                                }

                                //TODO notify streamer of position
                            } // fine
                            Err(Error::SeekError(_)) => {
                                decoder.reset();
                                resampling_buffer.clear();
                                if let Some(r) = resampler.as_mut() {
                                    r.reset();
                                }
                                resampled_len = 0;
                                seek_pending = true;
                                /* position unknown → re-seek if needed */
                            }
                            Err(Error::IoError(e)) if e.kind() == UnexpectedEof => {
                                finished.store(true, std::sync::atomic::Ordering::Relaxed);
                                return Ok(());
                            }
                            Err(Error::ResetRequired) => {
                                decoder.reset(); /* then continue */
                                seek_pending = true;
                            }
                            Err(Error::IoError(_)) => {
                                /* real source failure → source is dead, bail/retry */
                                finished.store(true, std::sync::atomic::Ordering::Relaxed);
                                return Err(StreamErr::SeekError);
                            }
                            Err(_) => {
                                /* Unsupported/Limit — handle */
                                finished.store(true, std::sync::atomic::Ordering::Relaxed);
                                return Err(StreamErr::SeekError);
                            }
                        }
                    }
                    Ok(ControlCommand::Stop) => {
                        finished.store(true, std::sync::atomic::Ordering::Relaxed);
                        return Ok(());
                    }
                    Ok(ControlCommand::Rewind) => {
                        format
                            .seek(SeekMode::Coarse, SeekTo::TimeStamp { ts: 0, track_id })
                            .ok();
                        decoder.reset();
                    }
                    Ok(ControlCommand::AddGainFunction(gf)) => {
                        gain_function = Some(gf);
                        resampled_len = 0; // gain functions starts from the sample 0
                    }
                    Ok(ControlCommand::RemoveGainFunction) => {
                        gain_function = None;
                        resampled_len = 0;
                    } // nothing pending, continue
                    Err(_) => {}
                }

                let packet = match format.next_packet() {
                    Ok(packet) => {
                        if seek_pending {
                            let ts = packet.ts;
                            seek_pending = false;
                            resampled_len = 0;
                            if let Some(tb) = time_base {
                                let time = tb.calc_time(ts); // Time { seconds, frac }
                                let secs = time.seconds as f64 + time.frac;
                                last_seek_position
                                    .store(time.seconds, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                        packet
                    }
                    Err(Error::ResetRequired) => {
                        finished.store(true, std::sync::atomic::Ordering::Relaxed);
                        return Err(StreamErr::UnknownError);
                    }
                    Err(Error::IoError(err)) if err.kind() == UnexpectedEof => {
                        finished.store(true, std::sync::atomic::Ordering::Relaxed);
                        return Ok(());
                    }
                    Err(err) => {
                        eprintln!("packet read error: {err:#?}");
                        finished.store(true, std::sync::atomic::Ordering::Relaxed);
                        return Err(StreamErr::UnknownError);
                    }
                };

                while !format.metadata().is_latest() {
                    format.metadata().pop();
                }

                if packet.track_id() != track_id {
                    continue;
                }

                match decoder.decode(&packet) {
                    Ok(_decoded) => {
                        if sample_buf.is_none() {
                            let spec = *_decoded.spec();
                            let capacity = _decoded.capacity() as u64;
                            sample_buf = Some(SampleBuffer::<f32>::new(capacity, spec));
                        }
                        if let Some(buf) = &mut sample_buf {
                            buf.copy_interleaved_ref(_decoded);
                            if let Ok(rl) = resample(
                                &mut resampler,
                                &mut resampling_buffer,
                                &sender,
                                channels_size,
                                buf.samples(),
                                resampled_len,
                                &gain_function,
                            ) {
                                resampled_len += rl;
                            }
                        }
                    }
                    Err(Error::IoError(_)) | Err(Error::DecodeError(_)) => continue,
                    Err(_) => return Err(StreamErr::UnknownError),
                }
            }
        })
    }

    fn control_handle(&self) -> ControlHandle {
        self.control.clone()
    }

    fn get_copy(&self) -> Result<Box<dyn Streamer>, StreamErr> {
        Ok(Box::new(SingleStreamer::new(
            self.streamer_source.clone(),
            self.mime_type.clone(),
        )?))
    }
}
