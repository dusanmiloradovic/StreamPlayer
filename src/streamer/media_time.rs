//TODO
/*
This module should be a simplification of the callback handlers mechanism
Instead of keeping track of callbacks in stream_player, I will use the shared player_status
here and get the elapsed samples and durations from it.
I will also initiate and share media time (in form of atomic media_elapsed_samples from streamer
control handles.
The main thread will run for example 10 times per s, get the elapsed samples and adjust media time for
each control handle
We will also utilize this to call t he registered callbacks, since each callback will run in media time
once the media time passes the callback handlers will run.
For this to work, i need now to register callback handlers per control handles(since it depends on media time)
Forward seek will work by just adjusting the media time from the handler.
GOTCHA: If we forward seek , we will adjust the media by adding samples. That means that if there were
callbacks scheduled between old and new media time, they will all be triggered.
One solution for this is to cancel from the streamer every time we do forward or backwards seek
(maybe for backward not required, most probably we would want the callback to trigger every
time on media time)
Another solution for forward problem would be to keep the previous media time (media time will be increased
regularly). If there is a big discrepancy in media times (larger than what would be calculated based on sample rate + some offset)
then don't trigger the ones before that
Or even simpler, we remember the last seek, and when callback is due, we ignore all the callbacks
with the timing less than that. After we call the callback we reset the last_seek to None
 */