//! A laptop that is updated from a build that signed entries without a prefix. Its `ukai.db` was
//! written by that build (633beb3b0): it knew a desk and a phone, had a copy of the desk's `app`, and
//! had removed its own `shop` once and added it again.

use serde::Deserialize;

use super::*;

const DATABASE: &[u8] = include_bytes!("ukai.db");
const FACTS: &str = include_str!("facts.json");
const DATABASE_FILE: &str = "ukai.db";
const FLAG: &str = "--disallowed-tools=bash";

#[derive(Deserialize)]
struct Facts {
    laptop: String,
    desk: String,
    app: String,
    shop: String,
    copy: String,
    own: String,
    /// Of the phone.
    token: String,
}

fn updated() -> (Machine, Facts) {
    let machine = Machine::new();
    fs::create_dir_all(machine.ukai()).unwrap();
    fs::write(machine.ukai().join(DATABASE_FILE), DATABASE).unwrap();
    (machine, serde_json::from_str(FACTS).unwrap())
}

#[test]
fn projects_and_threads_stay_and_the_others_enroll_again() {
    let (machine, facts) = updated();
    for is_first in [true, false] {
        let running = machine.start().unwrap();
        assert_eq!(running.has_lost_others, is_first);
        let mut client = machine.client();
        assert_eq!(client.welcome.node, facts.laptop, "it keeps its key");
        assert_eq!(nodes(&mut client).len(), 1);

        let mut known = projects(&mut client);
        known.sort_by_key(|project| project.id != facts.app);
        let [app, shop] = &known[..] else {
            panic!("{known:?}");
        };
        assert_eq!((&app.id, &shop.id), (&facts.app, &facts.shop));
        assert_eq!(app.primary.machine, facts.desk);
        assert_eq!(shop.primary.path, facts.own);
        assert_eq!(app.copies.len(), 1);
        let copy = &app.copies[0].place;
        assert_eq!((&copy.machine, &copy.path), (&facts.laptop, &facts.copy));

        let mut threads: Vec<ThreadInfo> = client.request(&Request::ListThreads {}).unwrap();
        threads.sort_by_key(|thread| thread.id != SESSION);
        let ids: Vec<&str> = threads.iter().map(|thread| thread.id.as_str()).collect();
        assert_eq!(ids, [SESSION, ELSEWHERE]);
        assert_eq!(threads[0].project.as_deref(), Some(facts.app.as_str()));

        let port = find(&machine.state()).unwrap().port;
        assert!(Client::connect_with(port, &hello_with(&facts.token)).is_err());
        drop(client);
        running.stop();
    }
    let ukai = UkaiStore::open(&machine.ukai()).unwrap();
    assert!(ukai.is_made_folder(&facts.copy).unwrap());
    assert!(!ukai.is_made_folder(&facts.own).unwrap());
    let owned = ukai.owned_sessions().unwrap();
    assert!(owned.iter().any(|session| session.flags == [FLAG]));
}

/// The desk has the project from before too, and what either of them says of it has to fit.
#[test]
fn a_machine_that_enrolls_again_agrees_on_the_projects() {
    let ((laptop, facts), desk) = (updated(), Machine::new());
    let (laptop_up, mut at_laptop) = laptop.up();
    let (desk_up, mut at_desk) = desk.up();
    join(&mut at_laptop, &mut at_desk);
    let known = projects(&mut at_laptop);
    assert_eq!(known.len(), 2);
    wait_until(&mut at_desk, |client| projects(client) == known);
    at_desk
        .request::<Value>(&Request::RemoveProject {
            project: facts.shop.clone(),
        })
        .unwrap();
    wait_until(&mut at_laptop, |client| projects(client).len() == 1);
    drop((at_laptop, at_desk));
    laptop_up.stop();
    desk_up.stop();
}
