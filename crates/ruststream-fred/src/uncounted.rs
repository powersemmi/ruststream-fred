//! The words of the reason a subscription gives where nothing counts its attempts.

/// The reason of a subscription that reads the payload alone: what the mode does not count, the
/// part every mode shares, and what helps on this one.
macro_rules! payload_alone {
    ($uncounted:literal, $way_out:literal) => {
        concat!(
            $uncounted,
            ", and this subscription reads the payload alone (an envelope without headers, such \
             as `NoOp`). ",
            $way_out
        )
    };
}

/// The reason of a subscription that reads headers, where a retry copy can carry the count: what
/// the mode does not count and what helps.
macro_rules! headed {
    ($uncounted:literal) => {
        headed!(
            $uncounted,
            "Name a publisher that writes headers with `.out_retry(policy)`, and a retry copy \
             carries the count"
        )
    };
    ($uncounted:literal, $way_out:literal) => {
        concat!($uncounted, ". ", $way_out)
    };
}

pub(crate) use {headed, payload_alone};
