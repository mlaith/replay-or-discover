**`events.parquet`** contains 351,469,332 cleaned listening events, one row per play. The columns are `user_id`, `artist_id`, `album_id`, `track_id`, and `timestamp` (Unix seconds in UTC).

**`users.parquet`** contains one row per user, with `user_id` and `country`. The two files link on `user_id`, which connects each play to the listener’s country code.

&nbsp;