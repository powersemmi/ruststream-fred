//! Holding a pending entry of a claiming subscription until its retry is due.

/// Renews the idle time of the entries that are still the consumer's.
///
/// `KEYS[1]` is the stream. `ARGV` is the group, the consumer, the idle time to set in
/// milliseconds, then for each entry its id and the delivery count the read reported. The answer
/// lists the ids still held.
///
/// The delivery count is the guard: every claim of an entry raises it, so a count that moved means
/// another read took the entry, this consumer's own included. `JUSTID` leaves the count as it is,
/// which makes a repeat of the script safe.
pub(crate) const RENEW_SCRIPT: &str = r"
local held = {}
for i = 4, #ARGV, 2 do
  local id = ARGV[i]
  local p = redis.call('XPENDING', KEYS[1], ARGV[1], id, id, 1)[1]
  if p and p[2] == ARGV[2] and p[4] == tonumber(ARGV[i + 1]) then
    if redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, id, 'IDLE', ARGV[3], 'JUSTID')[1] then
      held[#held + 1] = id
    end
  end
end
return held
";
