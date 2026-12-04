#[derive(Clone, Debug, PartialEq, Eq)]
struct SharedList {
    title: &'static str,
    revision: u64,
    edited_at_ms: u64,
}

struct Rename {
    title: &'static str,
    expected_revision: u64,
    edited_at_ms: u64,
}

struct Peer {
    list: SharedList,
    local_time_ms: u64,
}

impl Peer {
    fn propose_rename(&self, title: &'static str) -> Rename {
        Rename {
            title,
            expected_revision: self.list.revision,
            edited_at_ms: self.local_time_ms,
        }
    }

    fn apply_committed(&mut self, command: &Rename) {
        if command.expected_revision == self.list.revision {
            self.list.title = command.title;
            self.list.revision += 1;
            self.list.edited_at_ms = command.edited_at_ms;
        }
    }
}

#[test]
fn committed_rename_uses_the_proposers_timestamp_on_both_peers() {
    let initial_list = SharedList {
        title: "Inbox",
        revision: 1,
        edited_at_ms: 1_699_999_999_000,
    };
    let mut a = Peer {
        list: initial_list.clone(),
        local_time_ms: 1_700_000_000_000,
    };
    let mut b = Peer {
        list: initial_list,
        local_time_ms: 1_700_000_005_000,
    };

    let command = a.propose_rename("Today");
    a.local_time_ms += 100;

    a.apply_committed(&command);
    b.apply_committed(&command);

    assert_eq!(a.list, b.list);
    assert_eq!(
        a.list,
        SharedList {
            title: "Today",
            revision: 2,
            edited_at_ms: 1_700_000_000_000,
        }
    );
}
