use std::collections::BTreeSet;

#[derive(Default)]
struct SharedList {
    items: Vec<&'static str>,
    applied_operations: BTreeSet<u64>,
}

impl SharedList {
    fn apply_committed_add(&mut self, operation_id: u64, text: &'static str) {
        if self.applied_operations.insert(operation_id) {
            self.items.push(text);
        }
    }
}

fn main() {
    let mut list = SharedList::default();

    // Replay the original add and its retry in committed log order.
    for (operation_id, text) in [(1, "Milk"), (1, "Milk")] {
        list.apply_committed_add(operation_id, text);
    }
    assert_eq!(list.items, ["Milk"]);
    println!("After retry: {:?}", list.items);

    list.apply_committed_add(2, "Milk");
    assert_eq!(list.items, ["Milk", "Milk"]);
    println!("After a separate add: {:?}", list.items);
}
