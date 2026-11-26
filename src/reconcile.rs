//! Deciding an item's next state from what its host files show.
//!
//! The coordinator polls each item on a host and applies [`step`]. The same
//! rule serves normal following and recovery after a restart or a sleep: the
//! host files are the record of what happened while the coordinator was away.

use crate::host::{LOG_CHUNK, Poll};
use crate::model::{Kind, State, Stop};

/// What to do with an item after a poll.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// Nothing changed that needs a state update.
    Wait,
    /// The item took the host lock at this time.
    Started(i64),
    /// The item finished with this exit status.
    Ended(i32),
    /// The host has no record of the item; it was never launched.
    Requeue,
    /// The item's process is gone without an exit status.
    Lost,
}

/// Decides the next step for an item in `state` from a poll of its files.
#[must_use]
pub fn step(state: State, poll: &Poll) -> Step {
    let files = match poll {
        Poll::Missing if state == State::Starting => return Step::Requeue,
        Poll::Missing => return Step::Lost,
        Poll::Present(files) => files,
    };
    // A full chunk means more log remains; finish only after reading it all.
    let log_drained = files.log.len() < LOG_CHUNK;
    match (files.exit, files.started) {
        (Some(code), _) if log_drained => Step::Ended(code),
        (None, _) if !files.alive => Step::Lost,
        (None, Some(at)) if state == State::Starting => Step::Started(at),
        _ => Step::Wait,
    }
}

/// The exit status `timeout` returns when it stops a command.
const TIMEOUT_EXIT: i32 = 124;

/// The terminal state of an item that ended with `exit` (`None` if lost).
#[must_use]
pub fn final_state(kind: Kind, stop: Option<Stop>, exit: Option<i32>, has_limit: bool) -> State {
    match (kind, stop, exit) {
        (_, Some(Stop::Cancel), _) => State::Cancelled,
        (Kind::Lease, Some(Stop::Release), _) => State::Released,
        (_, _, None) => State::Lost,
        (Kind::Lease, _, Some(_)) => State::Expired,
        (Kind::Job, _, Some(TIMEOUT_EXIT)) if has_limit => State::TimedOut,
        (Kind::Job, _, Some(_)) => State::Exited,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host::Files;

    fn files(started: Option<i64>, exit: Option<i32>, alive: bool) -> Poll {
        Poll::Present(Files {
            started,
            exit,
            alive,
            log: Vec::new(),
        })
    }

    #[test]
    fn missing_directory() {
        assert_eq!(step(State::Starting, &Poll::Missing), Step::Requeue);
        assert_eq!(step(State::Running, &Poll::Missing), Step::Lost);
    }

    #[test]
    fn waiting_for_the_lock() {
        assert_eq!(step(State::Starting, &files(None, None, true)), Step::Wait);
    }

    #[test]
    fn took_the_lock() {
        assert_eq!(
            step(State::Starting, &files(Some(50), None, true)),
            Step::Started(50)
        );
        assert_eq!(
            step(State::Running, &files(Some(50), None, true)),
            Step::Wait
        );
    }

    #[test]
    fn finished_while_away() {
        // The coordinator slept through the whole job: it still sees Starting.
        assert_eq!(
            step(State::Starting, &files(Some(50), Some(0), false)),
            Step::Ended(0)
        );
        assert_eq!(
            step(State::Running, &files(Some(50), Some(2), false)),
            Step::Ended(2)
        );
    }

    #[test]
    fn reads_the_whole_log_before_ending() {
        let poll = Poll::Present(Files {
            started: Some(1),
            exit: Some(0),
            alive: false,
            log: vec![b'x'; LOG_CHUNK],
        });
        assert_eq!(step(State::Running, &poll), Step::Wait);
    }

    #[test]
    fn process_gone_without_exit() {
        assert_eq!(
            step(State::Running, &files(Some(5), None, false)),
            Step::Lost
        );
        assert_eq!(step(State::Starting, &files(None, None, false)), Step::Lost);
    }

    #[test]
    fn final_states() {
        use Kind::{Job, Lease};
        assert_eq!(final_state(Job, None, Some(0), false), State::Exited);
        assert_eq!(final_state(Job, None, Some(124), false), State::Exited);
        assert_eq!(final_state(Job, None, Some(124), true), State::TimedOut);
        assert_eq!(
            final_state(Job, Some(Stop::Cancel), Some(143), true),
            State::Cancelled
        );
        assert_eq!(final_state(Job, None, None, false), State::Lost);
        assert_eq!(final_state(Lease, None, Some(0), false), State::Expired);
        assert_eq!(
            final_state(Lease, Some(Stop::Release), Some(0), false),
            State::Released
        );
        assert_eq!(
            final_state(Lease, Some(Stop::Release), None, false),
            State::Released
        );
    }
}
