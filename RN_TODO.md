# React Native port — TODO / gotchas

Target: expose this crate as a React Native library via
[`uniffi-bindgen-react-native`](https://github.com/jhugman/uniffi-bindgen-react-native) (`ubrn`),
which generates a C++ JSI Turbo Module from UniFFI interfaces.

Ordered roughly by how much work each item costs.

---

## 0. Suggested first step

Before wiring up any RN build, add a `ffi` module that defines the **exported**
surface — handle types, callback traits, plain enums/records — as a facade over
the existing internals. That forces the `&mut self` / `Box<dyn Fn>` redesign
below while it is still just a Rust refactor, rather than after the RN build is
in the loop.

---

## 1. Maturity / versioning

- The docs still carry an explicit *"early development, should not yet be used
  in production"* warning.
- A rename to `uniffi-bindgen-javascript` is planned.
- Pin `ubrn` and the `uniffi` crate to **exactly matching versions**. Mismatched
  uniffi versions between the crate and the bindgen is the most common build
  failure in UniFFI-land.
- Check `uniffi`'s MSRV against `edition = "2024"` in `Cargo.toml`.

## 2. `&mut self` does not cross the FFI

Exported object methods take `&self` or `Arc<Self>`. Currently broken:

- `StreamPlayerImpl::start(&mut self)` — `src/stream_player.rs:91`
- `Mixer::set_normalize_gain(&mut self)` — `src/streamer/mixer.rs:160`
- `Mixer::add(&mut self, ...)` — `src/streamer/mixer.rs:174`
- `Mixer::set_weight(&mut self, ...)` — `src/streamer/mixer.rs:272`

The codebase already has the answer: `MixerHandle` and `ControlHandle` are
`&self`-only with interior mutability. **Those are the UniFFI surface**, not
`Mixer` / `StreamPlayerImpl`. Plan on the exported layer being handle types
exclusively.

## 3. `Box<dyn Trait>` and closures do not exist in UniFFI

- `PlayListStreamer::new(streamers: Vec<Box<dyn Streamer>>)` —
  `src/streamer/playlist.rs:34` → must become `Vec<Arc<dyn Streamer>>`, and
  `Streamer` needs `Send + Sync` (currently `Send` only,
  `src/streamer/mod.rs:156`), plus `#[uniffi::export(with_foreign)]` if JS
  should ever implement it.
- `add_callback(after: Duration, callback: Box<dyn Fn() + Send>)` —
  `src/streamer/mod.rs:54,77` → there is no closure type. Convert to a
  callback-interface trait:

  ```rust
  #[uniffi::export(callback_interface)]
  pub trait StreamerCallback: Send + Sync {
      fn on_fire(&self);
  }
  ```

- `add_gain_function(Arc<dyn Fn(usize) -> f32 + Send + Sync>)` —
  `src/streamer/mod.rs:146` → **do not expose.** It is invoked per-sample on the
  audio thread; each call would be a JSI hop. Keep it Rust-side as an enum
  (`Linear | Log | Curve(Vec<(u32, f32)>)`) and let JS pick the variant.

## 4. Threading — the real hazard

`ubrn` does same-thread JS→Rust calls, but Rust→JS callbacks must hop to the JS
thread via the `CallInvoker`.

- **Never let a cpal audio callback reach JS synchronously.** The
  `execute_callback` / `schedule_callback` path (`src/streamer/utils.rs:4`,
  `src/streamer/mixer.rs:307`) must push into a channel drained by a dedicated
  notifier thread. A blocking hop from the audio thread means xruns.
- Callback *delivery* timing is non-deterministic. Keep sample-accurate
  scheduling entirely in Rust; JS gets "this happened", never "do this now".
- Position updates: do not push at frame rate. Throttle to ~5 Hz, or let JS poll
  `get_play_time_ms()` (`src/stream_player.rs:217`) from `requestAnimationFrame`
  — polling is cheap since calls are same-thread.

## 5. Sync calls block the JS thread

`SingleStreamer::new` (`src/streamer/single.rs:121`) does symphonia probe +
format detection = I/O + parsing. On the JS thread that is a visible hitch.

- Option A: mark it `async` (UniFFI async fns become JS Promises) — but this
  pulls in an async runtime (`#[uniffi::export(async_runtime = "tokio")]`),
  which the current crossbeam-based crate avoids.
- Option B: keep it sync but do construction off-thread behind a callback.

## 6. GC-driven `Drop` is not deterministic

Objects are `Arc`-backed with Hermes finalizers. A `StreamPlayer` holding a cpal
`Stream` can be collected long after JS drops the reference — audio keeps
playing, device stays open. Always expose an explicit `stop()` / `close()` and
require JS to call it.

## 7. cpal on mobile — UniFFI will not help here

This is where a hand-written Kotlin/Swift Turbo Module is still needed alongside
the generated one. Notes below were checked against the cpal **0.17.3** source
(the version in `Cargo.lock`); nothing has been run on a device yet.

### 7.0 Rust fixes needed first

These are in this crate and affect every item below.

- [ ] **Sample-rate selection is broken on Android.**
      `StreamPlayerImpl::new` (`src/stream_player.rs:97-107`) takes the *first*
      config with a matching channel count and clamps the rate into it. cpal's
      Android backend lists one config per discrete rate (`min == max`),
      starting at 5512 Hz, so every request, including `DeviceDefault` and
      `Manual`, ends up at **5512 Hz**: very muffled, or the stream fails to
      open. Pick an `F32` config whose range contains the wanted rate, and fall
      back to `default_output_config()`.
- [ ] **No device-level pause.** `StreamCommand::Pause` / `Resume` are handled
      (`src/stream_player.rs:262-273`) but nothing sends them.
      `ControlHandle::pause()` only pauses the streamer: up to ~1.4 s of audio
      already in the ring buffer (48 kHz stereo) still plays, then the device
      stays open playing silence. Interruptions and "headphones unplugged" need
      an immediate stop, so expose `pause()` / `resume()` on the player.
- [ ] **No way to rebuild the stream.** `start()` consumes the streamer
      (`expect("start() called twice")`) and the data callback owns the ring
      consumer. Losing the device is therefore fatal. Split "open the output
      stream" from "start decoding" so the former can be repeated.
- [ ] **Stream errors are only printed.** `err_fn`
      (`src/stream_player.rs:226`) uses `eprintln!`, which does not reach logcat
      by default. Send errors to the notifier thread (§4) and log through
      `android_logger` / `oslog`.

### 7.1 Android: `JavaVM` + `Context`

cpal uses **AAudio via the `ndk` crate** (it dropped Oboe), so `minSdkVersion`
must be **26+**. AAudio itself needs no Java objects, but cpal calls
`AudioManager` over JNI when listing configs, and gets the VM and context from
the `ndk-context` crate.

- **Failure mode:** if `ndk-context` is not initialized, the first
  `default_output_config()` call panics with `android context was not
  initialized`. In this crate that happens inside `new_stream_player()`.
- `JNI_OnLoad` is not enough by itself: it provides the `JavaVM` but no
  `Context`. Use an explicit init call from Kotlin, which provides both.
- Pass the **application** context, not an `Activity` (which would leak and go
  stale), and hold it as a JNI *global* ref for the life of the process.
- `initialize_android_context` asserts that it is called only once. Guard it
  with `Once`, since an RN reload can re-run module init in the same process.

```rust
// Sketch, not compiled. Android-only deps: jni = "0.21", ndk-context = "0.1"
// (must resolve to the same ndk-context version cpal uses).
#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_audiolearn_NativeInit_init(
    env: jni::JNIEnv, _class: jni::objects::JClass, context: jni::objects::JObject,
) {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        let vm = env.get_java_vm().expect("JavaVM");
        let ctx = env.new_global_ref(context).expect("global ref");
        unsafe {
            ndk_context::initialize_android_context(
                vm.get_java_vm_pointer().cast(),
                ctx.as_obj().as_raw().cast(),
            );
        }
        std::mem::forget(ctx); // keep the global ref alive
    });
}
```

```kotlin
object NativeInit {
  init { System.loadLibrary("audio-learn-rn") } // the .so ubrn produces
  @JvmStatic external fun init(context: Context) // pass applicationContext
}
```

- [ ] Call it from an `androidx.startup` `Initializer` (or a `ContentProvider`).
      Turbo Modules load lazily, so relying on the Kotlin module being created
      first is a race against JS using the engine.
- [ ] Check that the symbol survives linking: the crate is a staticlib inside
      ubrn's `.so`, and an unreferenced `Java_*` function can be dropped
      (`UnsatisfiedLinkError`). If so, call it from the C++ adapter.
- [ ] Pass the device's native rate (`AudioManager.PROPERTY_OUTPUT_SAMPLE_RATE`)
      from Kotlin. cpal's "default" on Android is a heuristic preferring
      44.1 kHz, not a device query; many devices run at 48 kHz.

**Device changes:** on a disconnect (e.g. USB headset unplugged) cpal reports
`StreamError::DeviceNotAvailable` and the stream is dead.

- [ ] Reopen it from **another thread**; AAudio forbids stopping, closing or
      reopening from inside the error callback.
- [ ] Handle `ACTION_AUDIO_BECOMING_NOISY` in Kotlin by *pausing*, so music does
      not jump to the speaker.

### 7.2 iOS: `AVAudioSession`

cpal reads the shared session (sample rate, channel count, buffer duration) but
never sets its category or activates it. Without our own setup, the app gets the
default `.soloAmbient` category: audio may play, but it is muted by the
Ring/Silent switch and by locking the screen. That is easily mistaken for "no
sound", and it rules out background playback regardless of `Info.plist`.

```swift
let session = AVAudioSession.sharedInstance()
try session.setCategory(.playback, mode: .default)
try session.setActive(true)
```

- [ ] Run this before **constructing** the player, not just before `start()`:
      `new_stream_player()` reads the rate and channel count from the session.
      Have the JS wrapper `await session.activate()` first.
- [ ] Activate only when playback is about to begin; `.playback` interrupts
      other apps' audio. On stop, close the cpal stream, then call
      `setActive(false, options: .notifyOthersOnDeactivation)`.
- [ ] Surface activation errors to JS; `setActive` can fail, e.g. during a call.

cpal 0.17.3 does not observe session notifications, so Swift must:

| Notification | Action |
|---|---|
| `interruptionNotification` `.began` | Pause the player, update the UI state |
| `interruptionNotification` `.ended` | If `.shouldResume` is set: `setActive(true)`, then resume |
| `routeChangeNotification`, `.oldDeviceUnavailable` | Pause (headphones removed) |
| `routeChangeNotification`, other reasons | Compare `sampleRate` / channel count; rebuild the stream if changed |
| `mediaServicesWereResetNotification` | Reconfigure the session and rebuild the stream |

**Trap:** cpal's iOS `play()` does nothing if it thinks the stream is already
playing, and an interruption does not update that flag. Always send a
device-level `pause()` on `.began`, or resuming will silently do nothing
(depends on the pause fix in 7.0).

### 7.3 Background playback and lock-screen controls

None of this is reachable from Rust. Rust stays the single source of truth for
playback state; the session module mirrors it to the OS and sends OS commands
back.

**Both platforms**

- [ ] Commands: play, pause, stop, seek, next, previous.
- [ ] State out: playing/paused, position, duration, title, artist, artwork.
      Push on change only; the OS extrapolates position from the playback rate.
- [ ] Do not route lock-screen commands through JS, which may be suspended or
      torn down. Call Rust directly from Kotlin/Swift, through UniFFI's own
      Kotlin/Swift bindings or a small C ABI, against the **same** player
      instance JS uses (e.g. a registry keyed by player id).

**Android**

- [ ] Use a Media3 `MediaSessionService`. It expects a Media3 `Player`, so
      write a `SimpleBasePlayer` subclass that forwards to Rust; ExoPlayer is
      not needed.
- [ ] Manifest:

  ```xml
  <uses-permission android:name="android.permission.FOREGROUND_SERVICE" />
  <uses-permission android:name="android.permission.FOREGROUND_SERVICE_MEDIA_PLAYBACK" />

  <service
      android:name=".PlaybackService"
      android:foregroundServiceType="mediaPlayback"
      android:exported="true">
    <intent-filter>
      <action android:name="androidx.media3.session.MediaSessionService" />
    </intent-filter>
  </service>
  ```

- [ ] **Audio focus:** neither cpal nor `SimpleBasePlayer` requests it. Use
      `AudioManager.requestAudioFocus`: pause on loss, pause on transient loss
      and resume on gain, duck or pause on `CAN_DUCK`.
- [ ] Start the service **while the app is visible**. Android 17 blocks
      background audio without a visible activity or a suitable foreground
      service; apps targeting API 37 also need that service to have
      while-in-use capability, which a start from the foreground gives it.
      Test with `adb shell cmd audio set-enable-hardening throw`.
- [ ] Decide what swiping the app away does (`onTaskRemoved`): keep playing, or
      stop and close the Rust player.

**iOS**

- [ ] `UIBackgroundModes: [audio]` in `Info.plist`, plus the active `.playback`
      session from 7.2. Both are required.
- [ ] `MPNowPlayingInfoCenter` only *displays* metadata. The buttons need
      `MPRemoteCommandCenter` handlers (play, pause, next, previous,
      `changePlaybackPositionCommand`).
- [ ] Update elapsed time and playback rate on every play, pause and seek, or
      the lock-screen progress bar drifts.

### 7.4 Thread priority and underruns

The output callback is not the main worry: AAudio and CoreAudio run it on their
own high-priority threads, and cpal spawns no thread for it on either platform.
The threads at risk are **this crate's** `std::thread`s, which run at normal
priority: decoding (`src/streamer/single.rs:243`), mixing
(`src/streamer/mixer.rs:390`), playlist (`src/streamer/playlist.rs:220`) and the
ring-buffer feeder (`src/stream_player.rs:157`).

- The ~1 s ring buffer should absorb most scheduling delays, at the cost of
  seek and volume changes being heard late. Shrink it only after measuring.
- cpal leaves AAudio in its default performance mode and has no low-latency
  option. That suits music playback; low latency would need a cpal patch.
- [ ] **Measure first.** The callback hides underruns by writing `0.0`
      (`src/stream_player.rs:222`). Count them in an `AtomicU64` and expose it,
      ignoring the intentional silence during pause and after the end of track.
- [ ] If the ring buffer runs empty, raise the feeder, decoder, mixer and
      playlist threads (how-to below). They form a chain, so raising only the
      feeder does not help if the decoder is the slow part. Leave the callback
      timing and command threads (`src/stream_player.rs:173,199,258`) alone, and
      do not make decoding real-time.
- [ ] If the buffer stays full but audio still glitches, the callback thread is
      being delayed; see "cpal's callback thread" below.
- [ ] Keep the callback free of locks, allocation, logging and JNI/JS calls. It
      currently only pops from the ring and updates an atomic.
- [ ] Test **release** builds on a low-end Android device with the screen off,
      in battery saver, and while a JS-heavy screen is rendering. Debug Rust
      decoding and resampling is far slower and gives misleading results.

#### Raising a thread's priority from Rust

`std::thread` has no priority API, so call the OS through `libc`. A thread
raises itself: call the helper as the first line **inside** each
`thread::spawn` closure.

```toml
[target.'cfg(any(target_os = "android", target_os = "ios"))'.dependencies]
libc = "0.2"
```

```rust
// Sketch, not compiled for mobile. E.g. in src/streamer/utils.rs.
/// Raises the calling thread's priority. Does nothing on desktop.
pub(crate) fn raise_audio_thread_priority() {
    #[cfg(target_os = "android")]
    {
        // who = 0 means the calling thread; -16 = ANDROID_PRIORITY_AUDIO
        let rc = unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, -16) };
        if rc != 0 {
            eprintln!("setpriority failed: {}", std::io::Error::last_os_error());
        }
    }

    #[cfg(target_os = "ios")]
    {
        let rc = unsafe {
            libc::pthread_set_qos_class_self_np(
                libc::qos_class_t::QOS_CLASS_USER_INITIATED,
                0,
            )
        };
        if rc != 0 {
            eprintln!("setting QoS failed: {rc}");
        }
    }
}
```

- Android uses "nice" values: -20 to 19, default 0, lower = higher priority.
  iOS uses named quality-of-service classes.
- If the call is refused the thread keeps its normal priority: log and carry on
  (through the mobile logger from 7.0, not `eprintln!`).
- On Android a new thread inherits the nice value of the thread that spawned it,
  so anything spawned from a raised thread is raised too.

#### cpal's callback thread

Probably not needed: it only copies samples out of the ring buffer.

- **iOS:** CoreAudio already runs it at real-time priority; nothing to do.
- **Android:** cpal has no setting for it, but the data callback runs on that
  thread, so it can call `setpriority` (e.g. -19, `URGENT_AUDIO`) once, on its
  first run. Expect a small gain; normal apps generally cannot get real-time
  scheduling (`SCHED_FIFO`) for themselves.
- **Android, low-latency stream:** may get a higher-priority callback thread,
  but needs a cpal patch
  (`.performance_mode(AudioPerformanceMode::LowLatency)` on its stream builder)
  and costs smaller buffers and more battery. Poor trade for music playback.

### 7.5 Suggested order

1. Fix sample-rate selection, then get foreground playback on Android (7.0, 7.1).
2. Session setup and foreground playback on iOS (7.2).
3. Device-level pause and stream rebuild; then interruptions, route changes and
   audio focus.
4. Background service and lock-screen controls (7.3).
5. Measure underruns and tune (7.4).

References:
[AAudio guide](https://developer.android.com/ndk/guides/audio/aaudio/aaudio) ·
[Media3 background playback](https://developer.android.com/media/media3/session/background-playback) ·
[Android 17 background audio](https://developer.android.com/about/versions/17/changes/bg-audio) ·
[iOS media playback setup](https://developer.apple.com/documentation/avfoundation/configuring-your-app-for-media-playback)

### Module split

Turbo Native Modules are chosen **per module at registration time**, not per
library, so both can ship in one package:

| Module | Language | Registered in |
|---|---|---|
| engine (this crate) | Rust → generated C++ | `cxxModuleProvider()` in `OnLoad.cpp` / `RCTModuleProvider` |
| playback session / lifecycle | Kotlin + Swift | `BaseReactPackage.getModule()` / ObjC module |

Note a pure C++ Turbo Module has **no `Context` and no `Activity`** — another
reason the session module must be Kotlin/Swift.

## 8. Numeric types in TS

`u64` / `i64` map to `bigint`, which is awkward in RN app code.

- `ControlHandle::seek(time: u64)` — `src/streamer/mod.rs:132` → prefer `u32` ms
  or `f64` seconds.
- `Duration` is a UniFFI builtin, so `add_callback(after: Duration)` is fine.

## 9. Build / packaging

- `cargo-ndk` for 4 Android ABIs; xcframework for iOS device + simulator.
- Pin the NDK version.
- **16 KB page-size requirement** for Play Store (NDK r27+).
- `symphonia = { features = ["all"] }` compiles every codec — several MB per
  ABI in the shipped APK/IPA. Trim to the formats actually needed.

## 10. Expo

- Requires a dev build with a config plugin; will not run in Expo Go.
- New Architecture is mandatory (default since RN 0.76).
