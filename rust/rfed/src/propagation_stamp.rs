//! The propagation stamp: the last 32 bytes of a message handed to a
//! propagation node, which the node checks before it takes the message.
//!
//! LXMF makes the stamp in one of two forms. Both are weighed over a workblock
//! made from the message's transient id, the SHA-256 of the message without
//! its stamp, and a stamp is worth the leading zero bits of
//! SHA-256(workblock | stamp). In the older form the workblock is 1000 rounds
//! of HKDF over the transient id, 256,000 bytes: LXMF 1.1 makes this form, and
//! so do the apps whose stamper follows it. In the newer form the workblock is
//! the transient id itself: LXMF 1.3 makes this form, and takes a stamp in
//! either.
//!
//! The node takes a stamp in either form too. It has to take every form its
//! peers take: a peer that hands over a message whose stamp the node refuses
//! is held off for PN_STAMP_THROTTLE_SECS, and the message is dropped.
//!
//! A stamp is worth the more of its two forms. The node takes the message when
//! that worth meets its cost, stores the worth with the message, and compares
//! it with a peer's cost when it chooses what to offer that peer.
//! LXMF 1.3's own check reports the newer form's worth whenever that form
//! passes the cost it was asked, so a stamp made in the older form for a
//! higher cost would come out worth less than it is, and a peer asking that
//! cost would not be offered the message.

use std::thread;

use lxmf_rust::lx_stamper::{stamp_value, stamp_workblock, PN_VALIDATION_POOL_MIN_SIZE, STAMP_SIZE};
use lxmf_rust::LXMessage;
use reticulum_rust::identity::full_hash;

/// The rounds of the older form's workblock. LXMF 1.1 calls them
/// WORKBLOCK_EXPAND_ROUNDS_PN. LXMF 1.3 calls them
/// WORKBLOCK_EXPAND_ROUNDS_PN_LEGACY and gives WORKBLOCK_EXPAND_ROUNDS_PN the
/// newer form's 0, so the number is written out here.
const OLDER_FORM_ROUNDS: u32 = 1000;

/// A message whose stamp the node takes: its transient id, the message
/// without its stamp, what the stamp is worth, and the stamp.
pub type Taken = (Vec<u8>, Vec<u8>, u32, Vec<u8>);

/// What `stamp` is worth for the message with this transient id: the more of
/// its worth in the older form and its worth in the newer.
pub fn worth(transient_id: &[u8], stamp: &[u8]) -> u32 {
    let older = stamp_value(&stamp_workblock(transient_id, OLDER_FORM_ROUNDS), stamp);
    let newer = stamp_value(transient_id, stamp);
    older.max(newer)
}

/// One message as a propagation node is handed it: the message, then its
/// stamp. `None` when it is no longer than LXMF_OVERHEAD and a stamp, which
/// LXMF never takes for a message, or when its stamp is worth less than
/// `cost` in both forms.
pub fn validate_pn_stamp(transient_data: &[u8], cost: u32) -> Option<Taken> {
    if transient_data.len() <= LXMessage::LXMF_OVERHEAD + STAMP_SIZE {
        return None;
    }
    let (lxm_data, stamp) = transient_data.split_at(transient_data.len() - STAMP_SIZE);
    let transient_id = full_hash(lxm_data);
    let worth = worth(&transient_id, stamp);
    (worth >= cost).then(|| (transient_id, lxm_data.to_vec(), worth, stamp.to_vec()))
}

/// The messages of a batch whose stamps are worth `cost`, in the batch's
/// order. A batch of more than PN_VALIDATION_POOL_MIN_SIZE messages is split
/// across the machine's cores, as LXMF splits it across processes. The
/// messages of a part whose thread panicked are counted as refused.
pub fn validate_pn_stamps(transient_list: &[Vec<u8>], cost: u32) -> Vec<Taken> {
    if transient_list.len() <= PN_VALIDATION_POOL_MIN_SIZE {
        return validate_each(transient_list, cost);
    }
    let cores = thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
    let per_core = transient_list.len().div_ceil(cores);
    thread::scope(|scope| {
        let workers: Vec<_> = transient_list
            .chunks(per_core)
            .map(|messages| scope.spawn(move || validate_each(messages, cost)))
            .collect();
        workers.into_iter().flat_map(|worker| worker.join().unwrap_or_default()).collect()
    })
}

fn validate_each(messages: &[Vec<u8>], cost: u32) -> Vec<Taken> {
    messages.iter().filter_map(|message| validate_pn_stamp(message, cost)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A message for propagation as LXMF 1.3.2 on Reticulum 1.6.2 packs it,
    /// without its stamp: an LXMessage with desired_method PROPAGATED.
    const MESSAGE: &str = concat!(
        "888874d53e748ba542416cd1e065a2d5015bf1bad6aaef7180f8773fd822a8f4b76f75b5512e2832b860a06b76f3fa0e",
        "d810af8612c1b24753fdd146511ce0ba875892a02baa76dc2c8ca6e75a1f0c51316d230b2726de5635b75f435a4c80ae",
        "30af234cf3cd00b5934f08e9aaa296ed76bdeb2aca51b29a550b01324059ff7c40e36a6f3560a977265a6d2a173caaf9",
        "0a2ccaa3d8aa6800211c682b676f4920db8835fc084f8467abdc2b2b29d9a09804ea81b983d84f27cf2880df39e843ca",
        "b632f353cbd6eb165ea74080a171d2bd91b309d04e992ff64a2e92ac0c912cedc5c4ab83592ac54c8dca9b1b693b5e42",
    );
    /// Its transient id, as LXMF 1.3.2 gives it.
    const TRANSIENT_ID: &str = "9eff3be47fb80b131fd781daaf82cd8a17b8f8e35c4824c3249db8b98516e624";

    /// The message's stamp as LXMF 1.3.2 made it, in the newer form:
    /// `LXMessage.get_propagation_stamp(target_cost=8)`, then packed again, as
    /// LXMRouter does. LXMF 1.3.2 gives it a worth of 12.3984375 and takes it
    /// at 5. In the older form it is worth 0.
    const NEWER_FORM: &str = "166e86f493b86565f17dc7f81d1c0e4ae98c0db8ffab79e579ce7e788673bfe3";

    /// A stamp for the same message as LXMF 1.1.1 made it, in the older form:
    /// `LXStamper.generate_stamp(transient_id, 8,
    /// expand_rounds=WORKBLOCK_EXPAND_ROUNDS_PN)`, worth 8. In the newer form
    /// it is worth 0.
    const OLDER_FORM: &str = "a60e2037a021924c5e805306bade2f8db34a0979a05638b5e816d3b7af9d8fc1";

    /// A stamp worth 4 in both forms, which LXMF 1.3.2 refuses at 5.
    const WORTH_4_IN_BOTH: &str = "eb61f822ed4a1b433b34532d2c9cf5639b8e1920ce5125042dbd15f97e1a0474";

    /// The node's stamp cost of 8 less its flexibility of 3, as
    /// rust/rfed-nas.config sets them in [policy.default].
    const COST: u32 = 5;

    fn unhex(text: &str) -> Vec<u8> {
        (0..text.len()).step_by(2).map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap()).collect()
    }

    fn handed(stamp: &str) -> Vec<u8> {
        [unhex(MESSAGE), unhex(stamp)].concat()
    }

    #[test]
    fn a_stamp_in_the_newer_form_made_by_lxmf_1_3_2_is_taken() {
        let taken = validate_pn_stamp(&handed(NEWER_FORM), COST).expect("taken");
        assert_eq!(taken, (unhex(TRANSIENT_ID), unhex(MESSAGE), 12, unhex(NEWER_FORM)));
        assert!(
            lxmf_rust::lx_stamper::validate_pn_stamp(&handed(NEWER_FORM), COST).is_none(),
            "a check of the older form alone refuses it"
        );
    }

    #[test]
    fn a_stamp_in_the_older_form_made_by_lxmf_1_1_1_is_taken_as_before() {
        let older_form_alone = lxmf_rust::lx_stamper::validate_pn_stamp(&handed(OLDER_FORM), COST);
        assert_eq!(validate_pn_stamp(&handed(OLDER_FORM), COST), older_form_alone);
        assert_eq!(older_form_alone.map(|taken| taken.2), Some(8));
    }

    #[test]
    fn a_stamp_is_worth_the_more_of_its_two_forms() {
        let id = unhex(TRANSIENT_ID);
        let older = |stamp: &str| stamp_value(&stamp_workblock(&id, OLDER_FORM_ROUNDS), &unhex(stamp));
        let newer = |stamp: &str| stamp_value(&id, &unhex(stamp));
        assert_eq!((older(NEWER_FORM), newer(NEWER_FORM), worth(&id, &unhex(NEWER_FORM))), (0, 12, 12));
        assert_eq!((older(OLDER_FORM), newer(OLDER_FORM), worth(&id, &unhex(OLDER_FORM))), (8, 0, 8));
    }

    #[test]
    fn a_stamp_worth_less_than_the_cost_in_both_forms_is_refused() {
        let id = unhex(TRANSIENT_ID);
        let stamp = unhex(WORTH_4_IN_BOTH);
        assert_eq!(stamp_value(&stamp_workblock(&id, OLDER_FORM_ROUNDS), &stamp), 4);
        assert_eq!(stamp_value(&id, &stamp), 4);
        assert_eq!(validate_pn_stamp(&handed(WORTH_4_IN_BOTH), COST), None);
        assert_eq!(validate_pn_stamp(&handed(WORTH_4_IN_BOTH), 4).map(|taken| taken.2), Some(4));
    }

    #[test]
    fn a_message_no_longer_than_lxmf_overhead_and_a_stamp_is_refused_at_any_cost() {
        let short = vec![0u8; LXMessage::LXMF_OVERHEAD + STAMP_SIZE];
        assert_eq!(validate_pn_stamp(&short, 0), None);
        assert!(validate_pn_stamp(&[short, vec![0]].concat(), 0).is_some());
    }

    /// The batch's order is kept, which the node's count of what it dropped
    /// relies on, whether the batch is checked on one core or split.
    #[test]
    fn a_batch_keeps_its_order_on_one_core_or_split() {
        let stamps = [NEWER_FORM, OLDER_FORM, WORTH_4_IN_BOTH];
        let worths = [Some(12), Some(8), None];
        for count in [stamps.len(), PN_VALIDATION_POOL_MIN_SIZE + 1] {
            let batch: Vec<Vec<u8>> = (0..count).map(|n| handed(stamps[n % 3])).collect();
            let taken: Vec<u32> = validate_pn_stamps(&batch, COST).iter().map(|taken| taken.2).collect();
            let expected: Vec<u32> = (0..count).filter_map(|n| worths[n % 3]).collect();
            assert_eq!(taken, expected, "a batch of {count}");
        }
    }
}
