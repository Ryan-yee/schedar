//! Cron and timezone/DST fire-time calculation using `croner` and `chrono-tz`.

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use croner::Cron;

use crate::error::CoreError;
use crate::models::{MisfirePolicy, ScheduleKind};

/// Parses a cron expression (supports 5-field standard and 6-field with optional seconds).
fn parse_cron(expr: &str) -> Result<Cron, CoreError> {
    let trimmed = expr.trim();
    if trimmed.is_empty() {
        return Err(CoreError::InvalidCron {
            expr: expr.to_string(),
            reason: "expression is empty".to_string(),
        });
    }
    Cron::new(trimmed)
        .with_seconds_optional()
        .parse()
        .map_err(|err| CoreError::InvalidCron {
            expr: expr.to_string(),
            reason: err.to_string(),
        })
}

/// Validates a cron expression without computing occurrences.
pub fn validate_cron_expr(expr: &str) -> Result<(), CoreError> {
    let _ = parse_cron(expr)?;
    Ok(())
}

/// Parses an IANA timezone name (e.g. `"UTC"`, `"Asia/Shanghai"`, `"America/New_York"`).
pub fn parse_timezone(tz: &str) -> Result<Tz, CoreError> {
    tz.trim()
        .parse::<Tz>()
        .map_err(|_| CoreError::InvalidTimezone {
            timezone: tz.to_string(),
        })
}

/// Computes the next UTC fire time strictly after `after` for `cron_expr` evaluated in `tz_name`.
///
/// DST handling:
/// - **Spring Forward** (non-existent local wall time): skipped automatically by `croner`.
/// - **Fall Back** (repeated local wall time): fires only once on the first UTC offset occurrence;
///   if `after` falls on the first occurrence of an ambiguous wall clock time, the duplicate
///   second occurrence is skipped so a cron slot never fires twice for the same local time.
pub fn next_fire_time(
    cron_expr: &str,
    tz_name: &str,
    after: DateTime<Utc>,
) -> Result<DateTime<Utc>, CoreError> {
    let cron = parse_cron(cron_expr)?;
    let tz = parse_timezone(tz_name)?;
    let after_local = after.with_timezone(&tz);
    let after_naive = after_local.naive_local();

    let mut candidate_search = after_local;
    for _ in 0..8 {
        let next_local = cron
            .find_next_occurrence(&candidate_search, false)
            .map_err(|_| CoreError::NoNextFireTime {
                expr: cron_expr.to_string(),
                timezone: tz_name.to_string(),
            })?;

        // Skip duplicate wall-clock time during DST fall-back (same naive local time as `after`).
        if next_local.naive_local() == after_naive {
            candidate_search = next_local;
            continue;
        }

        // For an ambiguous local time, always select the earliest UTC offset occurrence.
        let resolved_utc = match next_local.naive_local().and_local_timezone(tz) {
            chrono::LocalResult::Single(dt) => dt.with_timezone(&Utc),
            chrono::LocalResult::Ambiguous(earliest, _latest) => earliest.with_timezone(&Utc),
            chrono::LocalResult::None => {
                candidate_search = next_local;
                continue;
            }
        };

        if resolved_utc <= after {
            candidate_search = next_local;
            continue;
        }

        return Ok(resolved_utc);
    }

    Err(CoreError::NoNextFireTime {
        expr: cron_expr.to_string(),
        timezone: tz_name.to_string(),
    })
}

/// Computes the initial `next_fire_at` when creating or re-enabling a scheduled job.
pub fn compute_initial_next_fire_at(
    schedule_kind: ScheduleKind,
    cron_expr: Option<&str>,
    tz_name: &str,
    run_at: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Result<Option<DateTime<Utc>>, CoreError> {
    match schedule_kind {
        ScheduleKind::None => Ok(None),
        ScheduleKind::Once => {
            let _ = parse_timezone(tz_name)?;
            let ts = run_at.ok_or_else(|| {
                CoreError::InvalidSchedule(
                    "`run_at` is required when schedule_kind is `once`".into(),
                )
            })?;
            Ok(Some(ts))
        }
        ScheduleKind::Cron => {
            let expr = cron_expr.ok_or_else(|| {
                CoreError::InvalidSchedule(
                    "`cron_expr` is required when schedule_kind is `cron`".into(),
                )
            })?;
            next_fire_time(expr, tz_name, now).map(Some)
        }
    }
}

/// Planned fire actions for a scheduled job slot after evaluating misfire policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MisfirePlan {
    pub slots_to_fire: Vec<DateTime<Utc>>,
    pub next_fire_at: Option<DateTime<Utc>>,
    pub disable_job: bool,
    pub skipped_slots: usize,
}

/// Evaluates whether `expected_fire_at` missed its grace window relative to `now`
/// and produces the exact slots to fire plus the next scheduled fire time.
#[allow(clippy::too_many_arguments)]
pub fn plan_schedule_fire(
    schedule_kind: ScheduleKind,
    cron_expr: Option<&str>,
    tz_name: &str,
    expected_fire_at: DateTime<Utc>,
    now: DateTime<Utc>,
    misfire_policy: MisfirePolicy,
    misfire_grace_ms: i32,
    max_misfire_catchup: i32,
) -> Result<MisfirePlan, CoreError> {
    let lag_ms = (now - expected_fire_at).num_milliseconds();
    let is_misfire = lag_ms > i64::from(misfire_grace_ms.max(0));

    match schedule_kind {
        ScheduleKind::None => Ok(MisfirePlan {
            slots_to_fire: Vec::new(),
            next_fire_at: None,
            disable_job: false,
            skipped_slots: 0,
        }),
        ScheduleKind::Once => {
            if is_misfire && misfire_policy == MisfirePolicy::Ignore {
                Ok(MisfirePlan {
                    slots_to_fire: Vec::new(),
                    next_fire_at: None,
                    disable_job: true,
                    skipped_slots: 1,
                })
            } else {
                Ok(MisfirePlan {
                    slots_to_fire: vec![expected_fire_at],
                    next_fire_at: None,
                    disable_job: true,
                    skipped_slots: 0,
                })
            }
        }
        ScheduleKind::Cron => {
            let expr = cron_expr.ok_or_else(|| {
                CoreError::InvalidSchedule(
                    "`cron_expr` is required when schedule_kind is `cron`".into(),
                )
            })?;

            if !is_misfire {
                let next = next_fire_time(expr, tz_name, expected_fire_at)?;
                return Ok(MisfirePlan {
                    slots_to_fire: vec![expected_fire_at],
                    next_fire_at: Some(next),
                    disable_job: false,
                    skipped_slots: 0,
                });
            }

            match misfire_policy {
                MisfirePolicy::Ignore => Ok(MisfirePlan {
                    slots_to_fire: Vec::new(),
                    next_fire_at: Some(next_fire_time(expr, tz_name, now)?),
                    disable_job: false,
                    skipped_slots: 1,
                }),
                MisfirePolicy::FireOnce => Ok(MisfirePlan {
                    slots_to_fire: vec![expected_fire_at],
                    next_fire_at: Some(next_fire_time(expr, tz_name, now)?),
                    disable_job: false,
                    skipped_slots: 0,
                }),
                MisfirePolicy::FireAll => {
                    let cap = max_misfire_catchup.max(1) as usize;
                    let mut slots = Vec::new();
                    let mut cursor = expected_fire_at;
                    while cursor <= now && slots.len() < cap {
                        slots.push(cursor);
                        cursor = next_fire_time(expr, tz_name, cursor)?;
                    }
                    let (next_fire_at, skipped_slots) = if cursor <= now {
                        (next_fire_time(expr, tz_name, now)?, 1)
                    } else {
                        (cursor, 0)
                    };
                    Ok(MisfirePlan {
                        slots_to_fire: slots,
                        next_fire_at: Some(next_fire_at),
                        disable_job: false,
                        skipped_slots,
                    })
                }
            }
        }
    }
}

/// Hard upper bound on cron slots expanded for a single backfill.
pub const MAX_BACKFILL_SLOTS: usize = 1000;

/// Expands all UTC fire times of `cron_expr` evaluated in `tz_name` within the inclusive
/// window `[start_time, end_time]`, rejecting results exceeding `max_slots`.
pub fn expand_cron_slots(
    cron_expr: &str,
    tz_name: &str,
    start_time: DateTime<Utc>,
    end_time: DateTime<Utc>,
    max_slots: usize,
) -> Result<Vec<DateTime<Utc>>, CoreError> {
    if start_time > end_time {
        return Err(CoreError::InvalidSchedule(
            "backfill start_time must be <= end_time".into(),
        ));
    }
    if max_slots == 0 {
        return Err(CoreError::InvalidSchedule("max_slots must be >= 1".into()));
    }
    let _ = parse_cron(cron_expr)?;
    let _ = parse_timezone(tz_name)?;

    let mut slots = Vec::new();
    let mut cursor = start_time - chrono::Duration::milliseconds(1);
    loop {
        let next = match next_fire_time(cron_expr, tz_name, cursor) {
            Ok(dt) => dt,
            Err(CoreError::NoNextFireTime { .. }) => break,
            Err(e) => return Err(e),
        };
        if next > end_time {
            break;
        }
        if slots.len() >= max_slots {
            return Err(CoreError::InvalidSchedule(format!(
                "backfill time window exceeds maximum of {max_slots} slots"
            )));
        }
        slots.push(next);
        cursor = next;
    }
    Ok(slots)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(rfc3339: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(rfc3339)
            .unwrap()
            .with_timezone(&Utc)
    }

    #[test]
    fn utc_cron_5_and_6_field() {
        let after = utc("2026-06-15T10:00:00Z");
        let next = next_fire_time("*/5 * * * *", "UTC", after).unwrap();
        assert_eq!(next, utc("2026-06-15T10:05:00Z"));

        let next_sec = next_fire_time("30 * * * * *", "UTC", after).unwrap();
        assert_eq!(next_sec, utc("2026-06-15T10:00:30Z"));
    }

    #[test]
    fn asia_shanghai_timezone() {
        // 2026-06-15T00:00:00Z == 2026-06-15T08:00:00+08:00
        let after = utc("2026-06-15T00:00:00Z");
        // Daily at 09:00 Asia/Shanghai == 01:00 UTC
        let next = next_fire_time("0 9 * * *", "Asia/Shanghai", after).unwrap();
        assert_eq!(next, utc("2026-06-15T01:00:00Z"));
    }

    #[test]
    fn dst_spring_forward_skips_nonexistent_local_time() {
        // America/New_York springs forward on 2024-03-10 at 02:00 EST -> 03:00 EDT.
        // 2024-03-10T06:00:00Z is 01:00 EST.
        // `croner` advances the nonexistent 02:30 slot to 03:00 EDT (07:00Z),
        // then resumes the normal 02:30 EDT schedule the next day.
        let after = utc("2024-03-10T06:00:00Z");
        let next = next_fire_time("30 2 * * *", "America/New_York", after).unwrap();
        let next_ny = next.with_timezone(&chrono_tz::America::New_York);
        assert!(next > after);
        assert_eq!(next, utc("2024-03-10T07:00:00Z"));
        assert_eq!(
            next_ny.format("%Y-%m-%d %H:%M").to_string(),
            "2024-03-10 03:00"
        );

        let following = next_fire_time("30 2 * * *", "America/New_York", next).unwrap();
        let following_ny = following.with_timezone(&chrono_tz::America::New_York);
        assert_eq!(
            following_ny.format("%Y-%m-%d %H:%M").to_string(),
            "2024-03-11 02:30"
        );
    }

    #[test]
    fn dst_fall_back_fires_only_once() {
        // America/New_York falls back on 2024-11-03 at 02:00 EDT -> 01:00 EST.
        // 01:30 occurs twice: 05:30Z (EDT) and 06:30Z (EST).
        let before = utc("2024-11-03T04:00:00Z"); // 00:00 EDT
        let first = next_fire_time("30 1 * * *", "America/New_York", before).unwrap();
        assert_eq!(first, utc("2024-11-03T05:30:00Z"));

        // Firing again from the first occurrence MUST advance to the next day, NOT 06:30Z.
        let second = next_fire_time("30 1 * * *", "America/New_York", first).unwrap();
        assert_eq!(second, utc("2024-11-04T06:30:00Z"));
    }

    #[test]
    fn invalid_cron_and_timezone_errors() {
        let now = utc("2026-06-15T10:00:00Z");
        assert!(validate_cron_expr("not a cron").is_err());
        assert!(validate_cron_expr("").is_err());
        assert!(next_fire_time("99 99 * * *", "UTC", now).is_err());
        assert!(next_fire_time("0 * * * *", "Mars/Olympus_Mons", now).is_err());
        assert!(compute_initial_next_fire_at(ScheduleKind::Once, None, "UTC", None, now).is_err());
        assert!(compute_initial_next_fire_at(ScheduleKind::Cron, None, "UTC", None, now).is_err());
        assert_eq!(
            compute_initial_next_fire_at(ScheduleKind::None, None, "UTC", None, now).unwrap(),
            None
        );
    }

    #[test]
    fn plan_schedule_fire_cron_normal_and_misfire_policies() {
        let slot = utc("2026-06-15T10:00:00Z");

        // Normal firing within grace window.
        let normal = plan_schedule_fire(
            ScheduleKind::Cron,
            Some("*/5 * * * *"),
            "UTC",
            slot,
            utc("2026-06-15T10:00:30Z"),
            MisfirePolicy::Ignore,
            60_000,
            10,
        )
        .unwrap();
        assert_eq!(normal.slots_to_fire, vec![slot]);
        assert_eq!(normal.next_fire_at, Some(utc("2026-06-15T10:05:00Z")));
        assert!(!normal.disable_job);
        assert_eq!(normal.skipped_slots, 0);

        // Late beyond grace window: 10:00, 10:05, 10:10, 10:15 are <= 10:17.
        let late_now = utc("2026-06-15T10:17:00Z");

        let ignored = plan_schedule_fire(
            ScheduleKind::Cron,
            Some("*/5 * * * *"),
            "UTC",
            slot,
            late_now,
            MisfirePolicy::Ignore,
            60_000,
            10,
        )
        .unwrap();
        assert!(ignored.slots_to_fire.is_empty());
        assert_eq!(ignored.next_fire_at, Some(utc("2026-06-15T10:20:00Z")));
        assert!(!ignored.disable_job);
        assert_eq!(ignored.skipped_slots, 1);

        let fire_once = plan_schedule_fire(
            ScheduleKind::Cron,
            Some("*/5 * * * *"),
            "UTC",
            slot,
            late_now,
            MisfirePolicy::FireOnce,
            60_000,
            10,
        )
        .unwrap();
        assert_eq!(fire_once.slots_to_fire, vec![slot]);
        assert_eq!(fire_once.next_fire_at, Some(utc("2026-06-15T10:20:00Z")));
        assert!(!fire_once.disable_job);
        assert_eq!(fire_once.skipped_slots, 0);

        let fire_all = plan_schedule_fire(
            ScheduleKind::Cron,
            Some("*/5 * * * *"),
            "UTC",
            slot,
            late_now,
            MisfirePolicy::FireAll,
            60_000,
            10,
        )
        .unwrap();
        assert_eq!(
            fire_all.slots_to_fire,
            vec![
                utc("2026-06-15T10:00:00Z"),
                utc("2026-06-15T10:05:00Z"),
                utc("2026-06-15T10:10:00Z"),
                utc("2026-06-15T10:15:00Z"),
            ]
        );
        assert_eq!(fire_all.next_fire_at, Some(utc("2026-06-15T10:20:00Z")));
        assert_eq!(fire_all.skipped_slots, 0);

        // FireAll capped at max_misfire_catchup = 2 skips remaining overdue slots.
        let fire_all_capped = plan_schedule_fire(
            ScheduleKind::Cron,
            Some("*/5 * * * *"),
            "UTC",
            slot,
            late_now,
            MisfirePolicy::FireAll,
            60_000,
            2,
        )
        .unwrap();
        assert_eq!(
            fire_all_capped.slots_to_fire,
            vec![utc("2026-06-15T10:00:00Z"), utc("2026-06-15T10:05:00Z")]
        );
        assert_eq!(
            fire_all_capped.next_fire_at,
            Some(utc("2026-06-15T10:20:00Z"))
        );
        assert_eq!(fire_all_capped.skipped_slots, 1);
    }

    #[test]
    fn plan_schedule_fire_once_and_none() {
        let slot = utc("2026-06-15T10:00:00Z");

        let once_normal = plan_schedule_fire(
            ScheduleKind::Once,
            None,
            "UTC",
            slot,
            utc("2026-06-15T10:00:10Z"),
            MisfirePolicy::Ignore,
            60_000,
            10,
        )
        .unwrap();
        assert_eq!(once_normal.slots_to_fire, vec![slot]);
        assert_eq!(once_normal.next_fire_at, None);
        assert!(once_normal.disable_job);
        assert_eq!(once_normal.skipped_slots, 0);

        let once_ignored = plan_schedule_fire(
            ScheduleKind::Once,
            None,
            "UTC",
            slot,
            utc("2026-06-15T10:05:00Z"),
            MisfirePolicy::Ignore,
            60_000,
            10,
        )
        .unwrap();
        assert!(once_ignored.slots_to_fire.is_empty());
        assert_eq!(once_ignored.next_fire_at, None);
        assert!(once_ignored.disable_job);
        assert_eq!(once_ignored.skipped_slots, 1);

        let once_fire_once = plan_schedule_fire(
            ScheduleKind::Once,
            None,
            "UTC",
            slot,
            utc("2026-06-15T10:05:00Z"),
            MisfirePolicy::FireOnce,
            60_000,
            10,
        )
        .unwrap();
        assert_eq!(once_fire_once.slots_to_fire, vec![slot]);
        assert!(once_fire_once.disable_job);
        assert_eq!(once_fire_once.skipped_slots, 0);

        let none_plan = plan_schedule_fire(
            ScheduleKind::None,
            None,
            "UTC",
            slot,
            utc("2026-06-15T10:05:00Z"),
            MisfirePolicy::FireAll,
            0,
            10,
        )
        .unwrap();
        assert!(none_plan.slots_to_fire.is_empty());
        assert_eq!(none_plan.next_fire_at, None);
        assert!(!none_plan.disable_job);
        assert_eq!(none_plan.skipped_slots, 0);
    }

    #[test]
    fn expand_cron_slots_inclusive_dst_and_cap() {
        // Inclusive bounds: 10:00, 10:05, 10:10
        let slots = expand_cron_slots(
            "*/5 * * * *",
            "UTC",
            utc("2026-06-15T10:00:00Z"),
            utc("2026-06-15T10:10:00Z"),
            10,
        )
        .unwrap();
        assert_eq!(
            slots,
            vec![
                utc("2026-06-15T10:00:00Z"),
                utc("2026-06-15T10:05:00Z"),
                utc("2026-06-15T10:10:00Z"),
            ]
        );

        // DST fall-back: 01:30 America/New_York fires only once on 2024-11-03.
        let dst_slots = expand_cron_slots(
            "30 1 * * *",
            "America/New_York",
            utc("2024-11-03T04:00:00Z"),
            utc("2024-11-04T08:00:00Z"),
            10,
        )
        .unwrap();
        assert_eq!(
            dst_slots,
            vec![utc("2024-11-03T05:30:00Z"), utc("2024-11-04T06:30:00Z"),]
        );

        // Exceeds cap.
        assert!(expand_cron_slots(
            "*/5 * * * *",
            "UTC",
            utc("2026-06-15T10:00:00Z"),
            utc("2026-06-15T10:15:00Z"),
            3,
        )
        .is_err());

        // Invalid range.
        assert!(expand_cron_slots(
            "*/5 * * * *",
            "UTC",
            utc("2026-06-15T11:00:00Z"),
            utc("2026-06-15T10:00:00Z"),
            10,
        )
        .is_err());
    }
}
