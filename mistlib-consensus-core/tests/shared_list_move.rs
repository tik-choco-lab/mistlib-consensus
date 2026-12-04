use std::collections::BTreeMap;

type Lists = BTreeMap<&'static str, Vec<&'static str>>;

struct MoveItem {
    item_id: &'static str,
    from: &'static str,
    to: &'static str,
}

fn apply_committed(lists: &mut Lists, command: MoveItem, render: impl FnOnce(&Lists)) {
    let source = lists.get_mut(command.from).unwrap();
    let position = source
        .iter()
        .position(|item| *item == command.item_id)
        .unwrap();
    let item = source.remove(position);
    lists.get_mut(command.to).unwrap().push(item);
    render(lists);
}

#[test]
fn committed_move_renders_the_item_once_at_its_destination() {
    let mut lists = Lists::from([("Inbox", vec!["card-7"]), ("Today", vec![])]);
    let command = MoveItem {
        item_id: "card-7",
        from: "Inbox",
        to: "Today",
    };
    let mut frames = Vec::new();

    apply_committed(&mut lists, command, |state| frames.push(state.clone()));

    let expected = Lists::from([("Inbox", vec![]), ("Today", vec!["card-7"])]);
    assert_eq!(lists, expected);
    assert_eq!(frames, [expected]);
}
