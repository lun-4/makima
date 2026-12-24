//! The question before a machine is shut out: whom it takes along, and whom it had shut out itself.
//!
//! `Open` asks the daemon for the impact (`RevocationImpactOf`), and so does every choice, since
//! whoever stays takes others along. Only the newest answer counts. A choice holds while a machine is
//! no question for a moment. `Confirm` sends what is on screen.
