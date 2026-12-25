//! State transition validation matching the RFC-0002 state machines.

use crate::error::CoreError;
use crate::models::{ExecutionStatus, TaskAttemptStatus, TaskInstanceStatus};

impl ExecutionStatus {
    /// Returns `true` if this execution status is immutable/terminal.
    pub const fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Canceled | Self::TimedOut | Self::Skipped
        )
    }

    /// Returns `true` if this execution is currently active (non-terminal).
    pub const fn is_active(&self) -> bool {
        !self.is_terminal()
    }

    /// Returns `true` if transitioning from `self` to `next` is permitted by RFC-0002.
    pub const fn can_transition_to(&self, next: Self) -> bool {
        use ExecutionStatus::*;
        matches!(
            (*self, next),
            (Pending, Running)
                | (Pending, Skipped)
                | (Pending, Canceled)
                | (Pending, Canceling)
                | (Running, Canceling)
                | (Running, Succeeded)
                | (Running, Failed)
                | (Running, TimedOut)
                | (Canceling, Canceled)
                | (Canceling, Failed)
                | (Canceling, TimedOut)
                | (Canceling, Succeeded)
        )
    }

    /// Validates a transition from `self` to `next`.
    pub fn ensure_transition_to(&self, next: Self) -> Result<(), CoreError> {
        if self.can_transition_to(next) {
            Ok(())
        } else {
            Err(CoreError::InvalidStateTransition {
                entity: "execution",
                from: self.as_str(),
                to: next.as_str(),
            })
        }
    }
}

impl TaskInstanceStatus {
    /// Returns `true` if this task instance status is immutable/terminal.
    pub const fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Canceled | Self::TimedOut | Self::Skipped
        )
    }

    /// Returns `true` if this task instance is currently active (non-terminal).
    pub const fn is_active(&self) -> bool {
        !self.is_terminal()
    }

    /// Returns `true` if transitioning from `self` to `next` is permitted by RFC-0002.
    pub const fn can_transition_to(&self, next: Self) -> bool {
        use TaskInstanceStatus::*;
        matches!(
            (*self, next),
            (Blocked, Ready)
                | (Blocked, Skipped)
                | (Blocked, Canceled)
                | (Ready, Dispatched)
                | (Ready, Canceled)
                | (Ready, Skipped)
                | (Dispatched, Ready) // Worker rejected (e.g. NO_AVAILABLE_SLOTS)
                | (Dispatched, Running)
                | (Dispatched, RetryWait)
                | (Dispatched, Failed)
                | (Dispatched, Canceled)
                | (Dispatched, TimedOut)
                | (Dispatched, Succeeded)
                | (Running, Succeeded)
                | (Running, RetryWait)
                | (Running, Failed)
                | (Running, TimedOut)
                | (Running, Canceled)
                | (RetryWait, Ready)
                | (RetryWait, Canceled)
        )
    }

    /// Validates a transition from `self` to `next`.
    pub fn ensure_transition_to(&self, next: Self) -> Result<(), CoreError> {
        if self.can_transition_to(next) {
            Ok(())
        } else {
            Err(CoreError::InvalidStateTransition {
                entity: "task_instance",
                from: self.as_str(),
                to: next.as_str(),
            })
        }
    }
}

impl TaskAttemptStatus {
    /// Returns `true` if this attempt status is immutable/terminal.
    pub const fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::TimedOut | Self::Canceled | Self::Lost
        )
    }

    /// Returns `true` if this attempt is currently active (non-terminal).
    pub const fn is_active(&self) -> bool {
        !self.is_terminal()
    }

    /// Returns `true` if transitioning from `self` to `next` is permitted by RFC-0002.
    pub const fn can_transition_to(&self, next: Self) -> bool {
        use TaskAttemptStatus::*;
        matches!(
            (*self, next),
            (Dispatched, Running)
                | (Dispatched, Succeeded)
                | (Dispatched, Failed)
                | (Dispatched, TimedOut)
                | (Dispatched, Canceled)
                | (Dispatched, Lost)
                | (Running, Succeeded)
                | (Running, Failed)
                | (Running, TimedOut)
                | (Running, Canceled)
                | (Running, Lost)
        )
    }

    /// Validates a transition from `self` to `next`.
    pub fn ensure_transition_to(&self, next: Self) -> Result<(), CoreError> {
        if self.can_transition_to(next) {
            Ok(())
        } else {
            Err(CoreError::InvalidStateTransition {
                entity: "task_attempt",
                from: self.as_str(),
                to: next.as_str(),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn execution_transitions() {
        assert!(ExecutionStatus::Pending.can_transition_to(ExecutionStatus::Running));
        assert!(ExecutionStatus::Pending.can_transition_to(ExecutionStatus::Skipped));
        assert!(ExecutionStatus::Running.can_transition_to(ExecutionStatus::Canceling));
        assert!(ExecutionStatus::Canceling.can_transition_to(ExecutionStatus::Canceled));
        assert!(!ExecutionStatus::Succeeded.can_transition_to(ExecutionStatus::Running));
        assert!(ExecutionStatus::Failed
            .ensure_transition_to(ExecutionStatus::Running)
            .is_err());
        assert!(ExecutionStatus::Succeeded.is_terminal());
        assert!(ExecutionStatus::Running.is_active());
    }

    #[test]
    fn task_instance_transitions() {
        assert!(TaskInstanceStatus::Blocked.can_transition_to(TaskInstanceStatus::Ready));
        assert!(TaskInstanceStatus::Ready.can_transition_to(TaskInstanceStatus::Dispatched));
        assert!(TaskInstanceStatus::Dispatched.can_transition_to(TaskInstanceStatus::Ready));
        assert!(TaskInstanceStatus::Dispatched.can_transition_to(TaskInstanceStatus::Running));
        assert!(TaskInstanceStatus::Running.can_transition_to(TaskInstanceStatus::RetryWait));
        assert!(TaskInstanceStatus::RetryWait.can_transition_to(TaskInstanceStatus::Ready));
        assert!(TaskInstanceStatus::RetryWait.can_transition_to(TaskInstanceStatus::Canceled));
        assert!(!TaskInstanceStatus::Ready.can_transition_to(TaskInstanceStatus::Succeeded));
        assert!(!TaskInstanceStatus::Canceled.can_transition_to(TaskInstanceStatus::Ready));
        assert!(TaskInstanceStatus::Skipped.is_terminal());
        assert!(TaskInstanceStatus::RetryWait.is_active());
    }

    #[test]
    fn task_attempt_transitions() {
        assert!(TaskAttemptStatus::Dispatched.can_transition_to(TaskAttemptStatus::Running));
        assert!(TaskAttemptStatus::Dispatched.can_transition_to(TaskAttemptStatus::Canceled));
        assert!(TaskAttemptStatus::Dispatched.can_transition_to(TaskAttemptStatus::Lost));
        assert!(TaskAttemptStatus::Running.can_transition_to(TaskAttemptStatus::Succeeded));
        assert!(TaskAttemptStatus::Running.can_transition_to(TaskAttemptStatus::Lost));
        assert!(!TaskAttemptStatus::Lost.can_transition_to(TaskAttemptStatus::Succeeded));
        assert!(TaskAttemptStatus::Lost.is_terminal());
        assert!(TaskAttemptStatus::Dispatched.is_active());
    }
}
