use std::collections::VecDeque;

use mistlib_consensus_core::{
    hotstuff::{Event, HotStuffState, MemoryBlockStore, NoopCrypto, Output},
    NodeId,
};

fn main() {
    let ids = ["1", "2", "3", "4"].map(|id| NodeId(id.into()));
    let mut validators = ids.clone().map(|id| {
        HotStuffState::new(
            id,
            ids.to_vec(),
            MemoryBlockStore::new(),
            NoopCrypto,
            Default::default(),
        )
    });
    let mut pending = VecDeque::new();
    for (sender, validator) in validators.iter_mut().enumerate() {
        pending.extend(
            validator
                .bootstrap()
                .into_iter()
                .map(|output| (sender, output)),
        );
    }

    let mut submitted = false;
    let mut applied = [false; 4];
    // Empty blocks keep the pipeline moving, so stop once every validator applies
    // the command. Bound delivery in case the example stops making progress.
    for _ in 0..256 {
        let (sender, output) = pending.pop_front().expect("HotStuff pipeline stalled");
        let mut deliver = |recipient: usize, msg| {
            let validator = &mut validators[recipient];
            let outputs = validator.step(Event::Message {
                from: ids[sender].clone(),
                msg,
            });
            pending.extend(outputs.into_iter().map(|output| (recipient, output)));
            // Queue the command on the view 2 leader before its votes arrive.
            if !submitted && validator.is_leader() {
                let outputs = validator.step(Event::ClientPropose {
                    command: b"hello".to_vec(),
                });
                pending.extend(outputs.into_iter().map(|output| (recipient, output)));
                submitted = true;
            }
        };

        match output {
            Output::Broadcast { msg } => {
                for recipient in (0..ids.len()).filter(|&recipient| recipient != sender) {
                    deliver(recipient, msg.clone());
                }
            }
            Output::SendMessage { to, msg } => {
                deliver(ids.iter().position(|id| *id == to).unwrap(), msg);
            }
            Output::ApplyCommitted { commands } => {
                for command in commands {
                    println!(
                        "validator {} applied #{} {}",
                        ids[sender].0,
                        command.sequence,
                        String::from_utf8_lossy(&command.command)
                    );
                }
                applied[sender] = true;
                if applied.into_iter().all(|done| done) {
                    return;
                }
            }
            _ => {}
        }
    }
    panic!("HotStuff delivery limit reached before every validator applied the command");
}
