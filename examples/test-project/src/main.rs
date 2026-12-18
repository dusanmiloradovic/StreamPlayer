use audio_learn::stream_player::{self, BitRateInfo};
use audio_learn::streamer::single::{SingleStreamer, StreamerSource};

fn main() {
    // Usage: cargo run -- [path-to-audio-file]
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "../../files/well-tempered-clavier-1.mp3".to_string());

    let streamer = SingleStreamer::new(StreamerSource::File(path.into()), "audio/mpeg".to_string())
        .expect("failed to open audio source");

    let mut player = stream_player::new_stream_player(Box::new(streamer), BitRateInfo::Streamer)
        .expect("failed to create player");
    let handle = player.start().expect("failed to start player");
    handle.join().unwrap();
}
