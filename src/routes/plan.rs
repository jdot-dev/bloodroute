//! Inspection and dispatch use the same filters and ordering. No probing or
//! prompt classification is needed to choose a model.
use super::{
    chat::Needs,
    config::{Access, Account, Manifest, Route, Strategy, Target},
    state::Snapshot,
};
use serde_json::{json, Value};

pub(super) struct Candidate<'a> {
    pub account: &'a Account,
    pub target: &'a Target,
    pub blocked: Option<&'static str>,
}

pub(super) struct Plan<'a, 'state> {
    pub manifest: &'a Manifest,
    pub data: &'state Snapshot,
    pub at: u64,
    pub allow_unpriced: bool,
}

/// Moves one eligible target from the highest-priority tier to its front using
/// deterministic weighted scheduling over durable sequence numbers.
fn weighted_first(rows: &mut [Candidate], seed: u64) {
    let Some(first) = rows.iter().position(|c| c.blocked.is_none()) else {
        return;
    };
    let priority = rows[first].target.priority;
    let mut total = 0u64;
    for c in rows
        .iter()
        .filter(|c| c.blocked.is_none() && c.target.priority == priority)
    {
        total = total.saturating_add(c.target.weight as u64);
    }
    if total == 0 {
        return;
    }
    let mut slot = seed % total;
    let mut chosen = first;
    for (i, c) in rows.iter().enumerate() {
        if c.blocked.is_none() && c.target.priority == priority {
            let w = c.target.weight as u64;
            if slot < w {
                chosen = i;
                break;
            }
            slot -= w;
        }
    }
    rows.swap(first, chosen);
}

impl<'a> Plan<'a, '_> {
    pub fn candidates(&self, route: &'a Route, need: Needs) -> Vec<Candidate<'a>> {
        let mut rows: Vec<_> = route
            .targets
            .iter()
            .map(|t| {
                let a = self
                    .manifest
                    .account(&t.account)
                    .expect("validated account");
                let blocked = if route.access == Access::Unpriced && !self.allow_unpriced {
                    Some("unpriced_disabled")
                } else {
                    need.mismatch(t, a.api)
                        .or_else(|| self.data.usage(&a.id).blocked(a, self.at))
                };
                Candidate {
                    account: a,
                    target: t,
                    blocked,
                }
            })
            .collect();
        rows.sort_by(|a, b| {
            let ua = self.data.usage(&a.account.id);
            let ub = self.data.usage(&b.account.id);
            let blocked = a.blocked.is_some().cmp(&b.blocked.is_some());
            if blocked != std::cmp::Ordering::Equal {
                return blocked;
            }
            let priority = a.target.priority.cmp(&b.target.priority);
            if priority != std::cmp::Ordering::Equal {
                return priority;
            }
            match route.strategy {
                Strategy::Balanced => ua.last.cmp(&ub.last),
                Strategy::Weighted => std::cmp::Ordering::Equal,
                Strategy::Latency => ua
                    .latency_ms
                    .cmp(&ub.latency_ms)
                    .then(ua.last.cmp(&ub.last)),
                Strategy::Cost => a
                    .target
                    .cost
                    .cmp(&b.target.cost)
                    .then(ua.latency_ms.cmp(&ub.latency_ms))
                    .then(ua.last.cmp(&ub.last)),
                Strategy::Health => ua
                    .failure_streak
                    .cmp(&ub.failure_streak)
                    .then(ua.latency_ms.cmp(&ub.latency_ms))
                    .then(ua.last.cmp(&ub.last)),
            }
        });
        if route.strategy == Strategy::Weighted {
            weighted_first(&mut rows, self.data.sequence);
        }
        rows
    }

    pub fn inspect(&self, route: &Route, need: Needs) -> Value {
        let rows = self.candidates(route, need);
        let mut candidates = Vec::new();
        for c in &rows {
            let a = c.account;
            let u = self.data.usage(&a.id);
            let (daily, minute) = u.remaining(a, self.at);
            let mut candidate = json!({"account":a.id,"api":a.api,"provider":a.provider,"model":c.target.model,
                "priority":c.target.priority,"cost":c.target.cost,"weight":c.target.weight,
                "blocked":c.blocked,"daily_left":daily,"minute_left":minute,
                "cooldown_seconds":u.cooldown_until.saturating_sub(self.at),"pending":u.pending,
                "last_outcome":u.last_outcome,"latency_ms":u.latency_ms,"completed":u.completed,
                "failure_streak":u.failure_streak,
                "usage_reports":u.usage_reports,"prompt_tokens":u.prompt_tokens,"completion_tokens":u.completion_tokens,
                "stream":c.target.stream,"tools":c.target.tools,"max_tokens":c.target.max_tokens,
                "max_input_bytes":c.target.max_input_bytes.unwrap_or(crate::BODY_LIMIT)});
            if let Some(model) = &c.target.expected_model {
                candidate["expected_model"] = json!(model);
            }
            candidates.push(candidate);
        }
        json!({"id":route.id,"access":route.access,"strategy":route.strategy,
            "max_attempts":route.max_attempts.unwrap_or(1),
            "selected":rows.first().filter(|c|c.blocked.is_none()).map(|c|json!({"account":c.account.id,"model":c.target.model})),
            "candidates":candidates})
    }

    pub fn status(&self) -> Value {
        let routes: Vec<_> = self
            .manifest
            .routes
            .iter()
            .map(|r| self.inspect(r, Needs::default()))
            .collect();
        json!({"sequence":self.data.sequence,"allow_unpriced":self.allow_unpriced,"routes":routes})
    }
}
