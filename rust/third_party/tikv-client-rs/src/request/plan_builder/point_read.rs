// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use super::{Dispatch, NoTarget, PdClient, PlanBuilder, Priority};
use crate::proto::kvrpcpb::{GetRequest, IsolationLevel};
use crate::store::Request as _;

impl<PdC: PdClient> PlanBuilder<PdC, Dispatch<GetRequest>, NoTarget> {
    /// Apply the Get context in one place. Chaining the individual setters
    /// can copy the whole dispatch plan between writes to the same request.
    /// Keep this equivalent to the six setters, including any future writes
    /// they make outside the request itself.
    pub(crate) fn point_read_context(
        mut self,
        source: String,
        priority: Priority,
        not_fill_cache: bool,
        isolation_level: IsolationLevel,
        task_id: u64,
        resource_group_tag: Option<Vec<u8>>,
    ) -> Self {
        let request = &mut self.plan.request;
        request.set_request_source(source);
        request.set_priority_value(priority.to_pb());
        request.set_not_fill_cache(not_fill_cache);
        request.set_isolation_level(isolation_level);
        request.set_task_id(task_id);
        if let Some(tag) = resource_group_tag {
            request.set_resource_group_tag(tag);
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::MockPdClient;
    use crate::request::Keyspace;
    use std::sync::Arc;

    #[test]
    fn get_context_matches_individual_setters_with_and_without_a_tag() {
        for keyspace in [Keyspace::Disable, Keyspace::Enable { keyspace_id: 47 }] {
            for tag in [None, Some(vec![]), Some(vec![1, 2, 3])] {
                let make = || {
                    let mut request = GetRequest::default();
                    request.set_resource_group_tag(vec![42]);
                    PlanBuilder::new(Arc::new(MockPdClient::default()), keyspace, request)
                };
                let expected = make()
                    .request_source("external_test")
                    .priority(Priority::from_i32(99))
                    .not_fill_cache(true)
                    .isolation_level(IsolationLevel::Rc)
                    .task_id(333)
                    .resource_group_tag(tag.clone());
                let actual = make().point_read_context(
                    "external_test".to_owned(),
                    Priority::from_i32(99),
                    true,
                    IsolationLevel::Rc,
                    333,
                    tag,
                );
                assert_eq!(actual.plan.request, expected.plan.request);
            }
        }
    }
}
