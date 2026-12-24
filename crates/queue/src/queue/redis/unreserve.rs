//! How a Redis job goes back to its queue as it was before a reservation, for a tick with no time left for it.

use std::sync::LazyLock;

use super::{RedisJob, owned_script};
use crate::Result;
use crate::queue::Reservation;
use crate::redis::client::Script;

/// Undoes a `RESERVE`: the job is next again, and the attempt that was cut short doesn't count.
static UNRESERVE: LazyLock<Script> = LazyLock::new(|| {
    owned_script(
        r"
        redis.call('zrem', reserved, ARGV[1])
        if redis.call('hincrby', attempts, ARGV[1], -1) <= 0 then
            redis.call('hdel', attempts, ARGV[1])
        end
        redis.call('lpush', available, ARGV[1])
        redis.call('rpush', notify, 1)
        return 1
        ",
    )
});

pub(super) async fn unreserve(job: &RedisJob) -> Result<Reservation> {
    job.run_owned(&UNRESERVE, None).await
}
