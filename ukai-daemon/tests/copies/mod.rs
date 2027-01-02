//! Copies between daemons. Where a copy must stop halfway, the source is a puppet: a node that the
//! test plays itself.

use std::{
    io::{BufRead, BufReader},
    path::Path,
    process::Command,
};

use ed25519_dalek::SigningKey;
use test_case::test_case;
use ukai_directory::{Body, Copy, Directory, Key, Location, NodeId, Project};
use ukai_net::{ByteStream, ByteWriter, Link};
use ukai_protocol::{CopyInfo, CopyPlan, PRIMARY_OFFLINE_CODE, Place, PluginsInfo, TransferState};
use ukai_transfer::{INSIDE_REPOSITORY, Source, WORKTREE};

use super::*;

const PATIENCE: Duration = Duration::from_secs(20);
const PUPPET_KEY: [u8; 32] = [9; 32];
const PUPPET_PROJECT: &str = "prj_0123456789ab";
const PUPPET_COPY: &str = "app-01234567";
/// Too big for one read, so that half a stream is half a copy.
const BIG_FILE_BYTES: usize = 1 << 20;

fn git(folder: &str, arguments: &[&str]) {
    let output = Command::new("git")
        .args(["-c", "user.name=t", "-c", "user.email=t@t"])
        .args(["-c", "commit.gpgsign=false"])
        .args(arguments)
        .current_dir(folder)
        .output()
        .unwrap();
    assert!(output.status.success(), "git {arguments:?}: {output:?}");
}

fn repository(machine: &Machine) -> String {
    let folder = machine.folder("app");
    fs::write(format!("{folder}/a"), "a").unwrap();
    fs::write(format!("{folder}/.gitignore"), "ignored\n").unwrap();
    fs::write(format!("{folder}/ignored"), "x").unwrap();
    git(&folder, &["init", "-q"]);
    git(&folder, &["add", "-A"]);
    git(&folder, &["commit", "-qm", "first"]);
    folder
}

fn plan(client: &mut Client, project: &str, to: &str) -> Result<CopyPlan, ClientError> {
    client.request(&Request::PlanCopy {
        project: project.to_owned(),
        to: to.to_owned(),
        from: None,
    })
}

fn copy(
    client: &mut Client,
    project: &str,
    to: &str,
    from: Option<&str>,
) -> Result<String, ClientError> {
    client.request(&Request::StartCopy {
        project: project.to_owned(),
        to: to.to_owned(),
        from: from.map(str::to_owned),
    })
}

fn remove(client: &mut Client, project: &str, on: &str, path: &str) -> Result<Value, ClientError> {
    client.request(&Request::RemoveCopy {
        project: project.to_owned(),
        machine: on.to_owned(),
        path: path.to_owned(),
    })
}

fn news(client: &mut Client, wanted: &str) -> TransferState {
    loop {
        if let Event::Transfer { id, state, .. } = client.next_event().unwrap()
            && id == wanted
        {
            return state;
        }
    }
}

fn end(client: &mut Client, id: &str) -> TransferState {
    loop {
        let state = news(client, id);
        if !matches!(state, TransferState::Copying { .. }) {
            return state;
        }
    }
}

fn copied(client: &mut Client, id: &str) -> String {
    match end(client, id) {
        TransferState::Copied { path } => path,
        state => panic!("{state:?}"),
    }
}

fn failure(client: &mut Client, id: &str) -> String {
    match end(client, id) {
        TransferState::Failed { message } => message,
        state => panic!("{state:?}"),
    }
}

fn copies(client: &mut Client) -> Vec<CopyInfo> {
    projects(client)
        .into_iter()
        .flat_map(|project| project.copies)
        .collect()
}

fn names(folder: &Path) -> Vec<String> {
    let Ok(entries) = fs::read_dir(folder) else {
        return Vec::new();
    };
    entries
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

fn knows(client: &mut Client, project: &ProjectInfo) {
    wait_until(client, |client| projects(client).contains(project));
}

#[test]
fn a_third_machine_has_a_project_copied_and_the_copy_removed() {
    let (desk, laptop, phone) = (Machine::new(), Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let (phone_up, mut at_phone) = phone.up();
    let folder = repository(&desk);
    let project = add(&mut at_desk, &folder).unwrap();
    join(&mut at_desk, &mut at_laptop);
    join(&mut at_desk, &mut at_phone);
    let (desk_id, laptop_id) = (at_desk.welcome.node.clone(), at_laptop.welcome.node.clone());
    phone_up.learn.send(laptop_up.address.clone()).unwrap();
    wait_until(&mut at_phone, |client| {
        sees_online(client, &laptop_id, true)
    });
    knows(&mut at_phone, &project);
    knows(&mut at_laptop, &project);

    laptop.clock.fetch_add(5_000_000, Ordering::Relaxed);
    let planned = plan(&mut at_phone, &project.id, &laptop_id).unwrap();
    assert_eq!(planned.from, desk_id);
    assert!(planned.files > 2 && planned.bytes > 0);
    let before = laptop.clock.load(Ordering::Relaxed);
    let id = copy(&mut at_phone, &project.id, &laptop_id, None).unwrap();
    let path = copied(&mut at_phone, &id);
    assert_eq!(copied(&mut at_laptop, &id), path);
    assert_eq!(names(&laptop.projects()).len(), 1);
    assert!(path.contains("/projects/app-") && planned.path.contains("/projects/app-"));
    let copy_of = |file: &str| Path::new(&path).join(file);
    assert_eq!(fs::read(copy_of("a")).unwrap(), b"a");
    assert!(!copy_of("ignored").exists());
    git(&path, &["fsck", "--strict"]);

    wait_until(&mut at_desk, |client| !copies(client).is_empty());
    let recorded = copies(&mut at_desk).remove(0);
    let after = laptop.clock.load(Ordering::Relaxed);
    assert!((before..=after).contains(&recorded.copied_at_ms));
    let place = Place {
        machine: laptop_id.clone(),
        path: path.clone(),
    };
    assert_eq!(recorded.place, place);
    assert_eq!(recorded.from, desk_id);
    assert!(recorded.created_by_ukai);

    let again = copy(&mut at_phone, &project.id, &laptop_id, None).unwrap_err();
    assert!(again.to_string().contains(&path), "{again}");
    assert!(copy(&mut at_phone, &project.id, &desk_id, None).is_err());
    assert!(remove(&mut at_phone, &project.id, &laptop_id, &folder).is_err());
    assert!(remove(&mut at_phone, &project.id, &desk_id, &folder).is_err());
    assert!(copy_of("a").exists() && Path::new(&folder).is_dir());

    fs::remove_dir_all(&path).unwrap();
    let id = copy(&mut at_phone, &project.id, &laptop_id, None).unwrap();
    assert_eq!(
        copied(&mut at_phone, &id),
        path,
        "a missing copy is made again"
    );
    remove(&mut at_phone, &project.id, &laptop_id, &path).unwrap();
    assert!(names(&laptop.projects()).is_empty());
    wait_until(&mut at_desk, |client| copies(client).is_empty());
    assert!(Path::new(&folder).join("a").exists());
    drop((at_desk, at_laptop, at_phone));
    for running in [desk_up, laptop_up, phone_up] {
        running.stop();
    }
}

#[test]
fn while_the_primary_is_offline_another_copy_can_be_the_source() {
    let (desk, laptop, tablet) = (Machine::new(), Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let (tablet_up, mut at_tablet) = tablet.up();
    let project = add(&mut at_desk, &repository(&desk)).unwrap();
    join(&mut at_desk, &mut at_laptop);
    join(&mut at_laptop, &mut at_tablet);
    knows(&mut at_laptop, &project);
    let (desk_id, laptop_id, tablet_id) = (
        at_desk.welcome.node.clone(),
        at_laptop.welcome.node.clone(),
        at_tablet.welcome.node.clone(),
    );
    let id = copy(&mut at_laptop, &project.id, &laptop_id, None).unwrap();
    let first = copied(&mut at_laptop, &id);
    fs::write(Path::new(&first).join("a"), "changed on the laptop").unwrap();
    drop(at_desk);
    desk_up.stop();
    wait_until(&mut at_tablet, |client| !copies(client).is_empty());

    for from in [None, Some(desk_id.as_str())] {
        match copy(&mut at_tablet, &project.id, &tablet_id, from) {
            Err(ClientError::Daemon(error)) => assert_eq!(error.code, PRIMARY_OFFLINE_CODE),
            other => panic!("{other:?}"),
        }
    }
    assert!(copy(&mut at_tablet, &project.id, &tablet_id, Some(&tablet_id)).is_err());
    let id = copy(&mut at_tablet, &project.id, &tablet_id, Some(&laptop_id)).unwrap();
    let second = copied(&mut at_tablet, &id);
    let changed = fs::read_to_string(Path::new(&second).join("a")).unwrap();
    assert_eq!(changed, "changed on the laptop");
    let sources: Vec<(String, String)> = copies(&mut at_tablet)
        .into_iter()
        .map(|copy| (copy.place.machine, copy.from))
        .collect();
    assert_eq!(sources.len(), 2);
    assert!(sources.contains(&(tablet_id, laptop_id)));
    drop((at_laptop, at_tablet));
    laptop_up.stop();
    tablet_up.stop();
}

#[test]
fn removing_a_copy_never_deletes_a_folder_the_user_added() {
    let (desk, laptop) = (Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let folder = repository(&desk);
    let project = add(&mut at_desk, &folder).unwrap();
    join(&mut at_desk, &mut at_laptop);
    knows(&mut at_laptop, &project);
    let (desk_id, laptop_id) = (at_desk.welcome.node.clone(), at_laptop.welcome.node.clone());
    let id = copy(&mut at_laptop, &project.id, &laptop_id, None).unwrap();
    let path = copied(&mut at_laptop, &id);

    let own = format!("{path}/own");
    fs::create_dir(&own).unwrap();
    let inner = add(&mut at_laptop, &own).unwrap();
    let refused = remove(&mut at_laptop, &project.id, &laptop_id, &path).unwrap_err();
    assert!(refused.to_string().contains("'own'"), "{refused}");
    assert!(Path::new(&own).is_dir());
    let forget = Request::RemoveProject { project: inner.id };
    at_laptop.request::<Value>(&forget).unwrap();

    let promote = Request::MakePrimary {
        project: project.id.clone(),
        machine: laptop_id.clone(),
    };
    at_laptop.request::<ProjectInfo>(&promote).unwrap();
    wait_until(&mut at_desk, |client| {
        copies(client)
            .iter()
            .any(|copy| copy.place.machine == desk_id)
    });
    assert!(remove(&mut at_laptop, &project.id, &laptop_id, &path).is_err());
    remove(&mut at_laptop, &project.id, &desk_id, &folder).unwrap();
    assert!(copies(&mut at_desk).is_empty());
    assert!(Path::new(&folder).join("a").exists() && Path::new(&path).join("a").exists());
    drop((at_desk, at_laptop));
    desk_up.stop();
    laptop_up.stop();
}

fn worktree(machine: &Machine) -> String {
    let main = repository(machine);
    let path = machine.root.path().join("worktree");
    git(&main, &["worktree", "add", "-q", path.to_str().unwrap()]);
    machine.folder("worktree")
}

fn subfolder(machine: &Machine) -> String {
    repository(machine);
    machine.folder("app/sub")
}

#[test_case(worktree, WORKTREE ; "git_worktree")]
#[test_case(subfolder, INSIDE_REPOSITORY ; "folder_in_a_repository")]
fn the_reason_for_a_refusal_reaches_the_client(folder: fn(&Machine) -> String, reason: &str) {
    let (desk, laptop) = (Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let project = add(&mut at_desk, &folder(&desk)).unwrap();
    join(&mut at_desk, &mut at_laptop);
    knows(&mut at_laptop, &project);
    let laptop_id = at_laptop.welcome.node.clone();
    let refused = plan(&mut at_laptop, &project.id, &laptop_id).unwrap_err();
    assert_eq!(refused.to_string(), reason);
    // The desk hears of a copy that it asked the laptop to make.
    let id = copy(&mut at_desk, &project.id, &laptop_id, None).unwrap();
    assert_eq!(failure(&mut at_desk, &id), reason);
    assert!(names(&laptop.projects()).is_empty() && copies(&mut at_laptop).is_empty());
    drop((at_desk, at_laptop));
    desk_up.stop();
    laptop_up.stop();
}

struct Puppet {
    _net: Net,
    link: Link,
    streams: flume::Receiver<ByteStream>,
}

impl Puppet {
    /// Joins a daemon as a machine that has the primary of a project.
    fn join(host: &Running, client: &mut Client) -> Self {
        Self::join_with(host, client, &json!({}))
    }

    /// As [`Self::join`], with contracts of other versions.
    fn join_with(host: &Running, client: &mut Client, contracts: &Value) -> Self {
        let net = Net::start(ukai_net::Options {
            secret: PUPPET_KEY,
            relay: Relay::Off,
            discovery: false,
            local_discovery: false,
            bind: Some((Ipv4Addr::LOCALHOST, 0).into()),
        })
        .unwrap();
        net.learn(host.address.clone());
        let link = net.dial(host.address.node()).recv().unwrap().unwrap();
        let key = SigningKey::from_bytes(&PUPPET_KEY);
        let node = NodeId::of(&key);
        let project = Project {
            name: "app".to_owned(),
            primary: Location {
                machine: node,
                path: "/puppet/app".to_owned(),
            },
            primary_created_by_ukai: false,
        };
        let id = Key::Project {
            project: PUPPET_PROJECT.to_owned(),
        };
        let entry = Directory::new(node)
            .write(id, Body::Project(project), &key, 1)
            .unwrap();
        let kind = Directory::new(node)
            .write(Key::Kind, Body::Kind { client_only: false }, &key, 1)
            .unwrap();
        for line in [
            json!({ "type": "hello", "version": PEER_VERSION, "name": "puppet", "secret": secret_of(&ticket(client)), "contracts": contracts, "kind": kind }),
            json!({ "type": "welcome" }),
            json!({ "type": "entries", "entries": [entry] }),
        ] {
            link.outgoing.send(format!("{line}\n")).unwrap();
        }
        wait_until(client, |client| {
            !projects(client).is_empty() && sees_online(client, &node.to_string(), true)
        });
        Self {
            _net: net,
            streams: link.streams.accept(),
            link,
        }
    }

    /// Waits to be asked for the project.
    fn asked(&self) -> ByteWriter {
        loop {
            let stream = self.streams.recv_timeout(PATIENCE).unwrap();
            if let Some(writer) = Self::for_project(stream) {
                return writer;
            }
        }
    }

    /// Whether it was asked for the project since then.
    fn is_asked(&self) -> bool {
        self.streams
            .try_iter()
            .any(|it| Self::for_project(it).is_some())
    }

    /// A daemon also asks about threads, which it has none of, and maybe more than once.
    fn for_project(stream: ByteStream) -> Option<ByteWriter> {
        let mut line = String::new();
        BufReader::new(stream.reader).read_line(&mut line).unwrap();
        let ask: Value = serde_json::from_str(&line).unwrap();
        if ask == json!({ "type": "watch" }) {
            return None;
        }
        assert_eq!(ask, json!({ "type": "send", "project": PUPPET_PROJECT }));
        Some(stream.writer)
    }
}

/// It comes after the prefix and the node.
pub(crate) fn secret_of(ticket: &str) -> &str {
    &ticket["ukai1".len() + 64..][..32]
}

/// A project as a real source streams it, in two halves.
fn streamed(machine: &Machine) -> (Vec<u8>, Vec<u8>) {
    let folder = machine.folder("puppets");
    // zstd cannot shrink it.
    let mut noise = 1_u64;
    let bytes: Vec<u8> = (0..BIG_FILE_BYTES)
        .map(|_| {
            noise ^= noise << 13;
            noise ^= noise >> 7;
            noise ^= noise << 17;
            noise as u8
        })
        .collect();
    fs::write(format!("{folder}/big"), bytes).unwrap();
    let mut stream = Vec::new();
    Source::open(Path::new(&folder), "git".as_ref())
        .unwrap()
        .send(&mut stream)
        .unwrap();
    let rest = stream.split_off(stream.len() / 2);
    (stream, rest)
}

/// A host with a copy that stopped halfway.
struct Halfway {
    host: Machine,
    up: Running,
    client: Client,
    puppet: Puppet,
    writer: ByteWriter,
    rest: Vec<u8>,
    id: String,
}

impl Halfway {
    fn new() -> Self {
        let host = Machine::new();
        let (first, rest) = streamed(&host);
        let (up, mut client) = host.up();
        let puppet = Puppet::join(&up, &mut client);
        let node = client.welcome.node.clone();
        let id = copy(&mut client, PUPPET_PROJECT, &node, None).unwrap();
        let mut writer = puppet.asked();
        writer.write_all(&first).unwrap();
        assert!(matches!(
            news(&mut client, &id),
            TransferState::Copying { .. }
        ));
        let unfinished = names(&host.projects());
        assert_eq!(unfinished.len(), 1);
        assert!(unfinished[0].starts_with(".incoming-"), "{unfinished:?}");
        Self {
            host,
            up,
            client,
            puppet,
            writer,
            rest,
            id,
        }
    }
}

/// Any machine that is let in can write that, and `revoke` keeps what it wrote. What the record says is what
/// the user is asked about.
#[test_case(false, true ; "only_another_machine_calls_a_copy")]
#[test_case(true, false ; "the_user_was_told_would_stay")]
fn a_folder_is_not_deleted_that(is_made: bool, created_by_ukai: bool) {
    let host = Machine::new();
    let folder = host.folder("own");
    if is_made {
        let store = UkaiStore::open(&host.ukai()).unwrap();
        store.add_made_folder(&folder).unwrap();
    }
    fs::write(Path::new(&folder).join("a"), "a").unwrap();
    let (up, mut client) = host.up();
    let puppet = Puppet::join(&up, &mut client);
    let machine = NodeId::try_from(client.welcome.node.clone()).unwrap();
    let key = SigningKey::from_bytes(&PUPPET_KEY);
    let node = NodeId::of(&key);
    let copy = Copy {
        path: folder.clone(),
        copied_at_ms: 1,
        from: node,
        created_by_ukai,
    };
    let id = Key::Copy {
        project: PUPPET_PROJECT.to_owned(),
        machine,
    };
    let planted = Directory::new(node).write(id, Body::Copy(copy), &key, 1);
    let line = json!({ "type": "entries", "entries": [planted.unwrap()] });
    puppet.link.outgoing.send(format!("{line}\n")).unwrap();
    wait_until(&mut client, |client| {
        copies(client)
            .iter()
            .any(|copy| copy.created_by_ukai == created_by_ukai)
    });

    remove(&mut client, PUPPET_PROJECT, &machine.to_string(), &folder).unwrap();
    assert!(copies(&mut client).is_empty());
    assert_eq!(names(Path::new(&folder)), ["a"]);
    drop((client, puppet));
    up.stop();
}

#[test]
fn requests_for_the_same_copy_share_one_transfer() {
    let Halfway {
        host,
        up,
        mut client,
        puppet,
        mut writer,
        rest,
        id,
    } = Halfway::new();
    let node = client.welcome.node.clone();
    let mut other = host.client();
    assert_eq!(copy(&mut other, PUPPET_PROJECT, &node, None).unwrap(), id);
    assert!(remove(&mut other, PUPPET_PROJECT, &node, "/x").is_err());
    writer.write_all(&rest).unwrap();
    writer.finish().unwrap();
    assert_eq!(copied(&mut client, &id), copied(&mut other, &id));
    assert_eq!(names(&host.projects()), [PUPPET_COPY]);
    assert!(!puppet.is_asked(), "once is enough");
    drop((client, other, puppet));
    up.stop();
}

#[test]
fn a_copy_that_breaks_off_leaves_nothing_and_can_be_made_again() {
    let Halfway {
        host,
        up,
        mut client,
        puppet,
        writer,
        id,
        ..
    } = Halfway::new();
    drop(writer);
    failure(&mut client, &id);
    assert!(names(&host.projects()).is_empty() && copies(&mut client).is_empty());

    let node = client.welcome.node.clone();
    let id = copy(&mut client, PUPPET_PROJECT, &node, None).unwrap();
    let (first, mut rest) = streamed(&host);
    // Everything but the end of the commit.
    rest.pop();
    let mut writer = puppet.asked();
    writer.write_all(&first).unwrap();
    writer.write_all(&rest).unwrap();
    writer.finish().unwrap();
    failure(&mut client, &id);
    assert!(names(&host.projects()).is_empty() && copies(&mut client).is_empty());

    let id = copy(&mut client, PUPPET_PROJECT, &node, None).unwrap();
    let (first, rest) = streamed(&host);
    let mut writer = puppet.asked();
    writer.write_all(&first).unwrap();
    writer.write_all(&rest).unwrap();
    writer.finish().unwrap();
    copied(&mut client, &id);
    drop((client, puppet));
    up.stop();
}

#[test]
fn a_project_removed_during_the_copy_leaves_no_folder() {
    let Halfway {
        host,
        up,
        mut client,
        puppet,
        mut writer,
        rest,
        id,
    } = Halfway::new();
    let forget = Request::RemoveProject {
        project: PUPPET_PROJECT.to_owned(),
    };
    client.request::<Value>(&forget).unwrap();
    writer.write_all(&rest).unwrap();
    writer.finish().unwrap();
    assert!(failure(&mut client, &id).contains(PUPPET_PROJECT));
    assert!(names(&host.projects()).is_empty());
    drop((client, puppet));
    up.stop();
}

#[test]
fn a_daemon_that_stops_or_dies_leaves_no_unfinished_copy() {
    let Halfway {
        host,
        up,
        client,
        puppet,
        writer,
        ..
    } = Halfway::new();
    drop(client);
    let store = || UkaiStore::open(&host.root.path().join("ukai")).unwrap();
    // This is how the next daemon would know, had this one been killed now.
    let recorded = store().temporary_folders().unwrap();
    let incoming = host.projects().join(names(&host.projects()).remove(0));
    assert_eq!(recorded, [incoming.to_str().unwrap()]);
    up.stop();
    assert!(names(&host.projects()).is_empty());
    assert!(store().temporary_folders().unwrap().is_empty());
    drop((writer, puppet));

    // The user's own, in a folder that was theirs before it was given to ukai.
    const THEIRS: [&str; 3] = [".incoming-0123abcd", ".incoming-photos", ".removing-soon"];
    let root = host.projects();
    let dead = root.join(".incoming-dead");
    let dead_path = dead.to_str().unwrap();
    store().add_temporary_folder(dead_path).unwrap();
    fs::create_dir_all(dead.join("app")).unwrap();
    for name in THEIRS.iter().chain(&["app-12345678"]) {
        fs::create_dir_all(root.join(name)).unwrap();
    }
    host.start().unwrap().stop();
    let mut left = names(&root);
    left.sort();
    assert_eq!(left, [&THEIRS[..], &["app-12345678"]].concat());
}

#[test]
fn contract_versions() {
    let version = |major, minor| json!({ "transfer": { "major": major, "minor": minor } });
    for (theirs, works) in [(version(1, 9), true), (version(2, 0), false)] {
        let host = Machine::new();
        let (up, mut client) = host.up();
        let puppet = Puppet::join_with(&up, &mut client, &theirs);
        let here = client.welcome.node.clone();
        let id = copy(&mut client, PUPPET_PROJECT, &here, None).unwrap();
        if works {
            drop(puppet.asked());
        }
        let failed = failure(&mut client, &id);
        assert_eq!(failed.contains("update one of them"), !works, "{failed}");
        drop((client, puppet));
        up.stop();
    }
}

const POLICY: &str = "--!strict
local plugin = require '@ukai-plugin'
local transfer = require '@ukai-contracts/transfer'
return plugin.consumer<<{ read broken: boolean? }>> {
  name = 'mine', requires = { transfer },
  init = function(context, settings)
    if settings.broken then
      error 'the policy is broken'
    end
    context:require(transfer):govern(context.owner, {
      receive = function(_self: transfer.Policy, receiving: transfer.Receiving): transfer.Decision
        return { folder = '../mine/' .. receiving.name, confirm = 'sure?' }
      end,
    })
  end,
}
";

/// A policy of the user names folders and asks, and copies wait for one that does not run.
#[test]
fn a_replaced_transfer_policy_decides() {
    let (desk, laptop) = (Machine::new(), Machine::new());
    laptop.plugin("mine", POLICY);
    let policy = |config: &str| {
        format!(
            "return {{ replace = {{ ['transfer-policy'] = {{ package = 'mine', config = {config} }} }}, grants = {{ ['transfer-policy'] = {{ 'ukai/transfer' }} }} }}"
        )
    };
    laptop.compose(&policy("{ broken = true }"));
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let project = add(&mut at_desk, &repository(&desk)).unwrap();
    join(&mut at_desk, &mut at_laptop);
    knows(&mut at_laptop, &project);
    let laptop_id = at_laptop.welcome.node.clone();
    let refused = plan(&mut at_laptop, &project.id, &laptop_id).unwrap_err();
    assert!(
        refused.to_string().contains("the policy is broken"),
        "{refused}"
    );
    let id = copy(&mut at_laptop, &project.id, &laptop_id, None).unwrap();
    assert!(failure(&mut at_laptop, &id).contains("does not run"));

    laptop.compose(&policy("{}"));
    at_laptop
        .request::<Value>(&Request::ReloadPlugins {})
        .unwrap();
    let planned = plan(&mut at_laptop, &project.id, &laptop_id).unwrap();
    assert_eq!(planned.confirm.as_deref(), Some("sure?"));
    let id = copy(&mut at_laptop, &project.id, &laptop_id, None).unwrap();
    let path = copied(&mut at_laptop, &id);
    let name = Path::new(&path).file_name().unwrap().to_str().unwrap();
    assert!(name.contains("mine-app"), "{name}");
    assert_eq!(names(&laptop.projects()), [name]);
    drop((at_desk, at_laptop));
    desk_up.stop();
    laptop_up.stop();
}

/// The machine with the project has a say too, whoever asks for the copy.
#[test]
fn a_policy_refuses_to_send() {
    const WHY: &str = "this one stays here";
    let (desk, laptop) = (Machine::new(), Machine::new());
    let receives = POLICY.split_once("      receive = ").unwrap().0;
    desk.plugin(
        "mine",
        &format!(
            "{receives}      send = function(): transfer.Verdict return {{ reject = '{WHY}' }} end,\n    }})\n  end,\n}}\n"
        ),
    );
    desk.compose(&format!(
        "return {{ replace = {{ ['transfer-policy'] = 'mine' }}, grants = {{ ['transfer-policy'] = {{ {GRANT} }} }} }}"
    ));
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let project = add(&mut at_desk, &repository(&desk)).unwrap();
    join(&mut at_desk, &mut at_laptop);
    knows(&mut at_laptop, &project);
    let laptop_id = at_laptop.welcome.node.clone();
    let id = copy(&mut at_laptop, &project.id, &laptop_id, None).unwrap();
    let failed = failure(&mut at_laptop, &id);
    assert!(failed.contains(WHY), "{failed}");
    assert!(names(&laptop.projects()).is_empty());
    drop((at_desk, at_laptop));
    desk_up.stop();
    laptop_up.stop();
}

const GRANT: &str = "'ukai/transfer'";

/// Whatever becomes of a policy of the user, the one that came with makima permits nothing for it.
#[test]
fn copies_wait_for_a_policy_that_breaks_at_run_time() {
    let (desk, laptop) = (Machine::new(), Machine::new());
    let refusing = POLICY.replace(
        "return { folder = '../mine/' .. receiving.name, confirm = 'sure?' }",
        "return { reject = 'not here' }",
    );
    laptop.plugin("mine", &refusing);
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let project = add(&mut at_desk, &repository(&desk)).unwrap();
    join(&mut at_desk, &mut at_laptop);
    knows(&mut at_laptop, &project);
    let laptop_id = at_laptop.welcome.node.clone();
    plan(&mut at_laptop, &project.id, &laptop_id).unwrap();
    let mut refused = |why: &str| {
        let planned = plan(&mut at_laptop, &project.id, &laptop_id);
        let planned = planned.unwrap_err().to_string();
        assert!(planned.contains(why), "{planned}");
        let id = copy(&mut at_laptop, &project.id, &laptop_id, None).unwrap();
        let failed = failure(&mut at_laptop, &id);
        assert!(failed.contains(why), "{failed}");
    };
    let policy = |config: &str, grants: &str| {
        format!(
            "return {{ replace = {{ ['transfer-policy'] = {{ package = 'mine', config = {config} }} }}, grants = {{ ['transfer-policy'] = {{ {grants} }} }} }}"
        )
    };
    laptop.compose("return {");
    refused("could not be applied");
    laptop.compose(&policy("{ broken = true }", GRANT));
    refused("the policy is broken");
    laptop.compose(&policy("{}", ""));
    refused("not granted");
    laptop.compose(&policy("{}", GRANT));
    refused("not here");
    laptop.compose(&policy("{ broken = true }", GRANT));
    refused("not here");
    laptop.compose("return {");
    refused("not here");

    laptop.compose("return {}");
    let id = copy(&mut at_laptop, &project.id, &laptop_id, None).unwrap();
    copied(&mut at_laptop, &id);
    drop((at_desk, at_laptop));
    desk_up.stop();
    laptop_up.stop();
}

/// `%s` runs in `init`.
const SILENT: &str = "--!strict
local plugin = require '@ukai-plugin'
local transfer = require '@ukai-contracts/transfer'
return plugin.consumer<<unknown>> {
  name = 'silent', requires = { transfer },
  init = function(context)
    %s
  end,
}
";

/// A policy that nobody could ask must not look like one that agrees.
#[test]
fn copies_wait_for_a_policy_that_never_registered() {
    const NO_LUCK: &str = "no luck";
    const NO_POLICY: &str = "registered no policy";
    let (desk, laptop) = (Machine::new(), Machine::new());
    let plugins = [
        (
            "misspelled",
            "context:require(transfer):govern(context.owner, { recieve = function() return {} end } :: any)",
        ),
        ("failed", "context:spawn(function() error 'no luck' end)"),
        (
            "busy",
            "context:spawn(function() while true do coroutine.yield() end end)",
        ),
        (
            "parent",
            "context:child(plugin.consumer<<unknown>> { name = 'inner', requires = { transfer }, init = function() error 'no luck' end })",
        ),
        ("idle", ""),
    ];
    for (name, body) in plugins {
        laptop.plugin(name, &SILENT.replace("%s", body));
    }
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let project = add(&mut at_desk, &repository(&desk)).unwrap();
    join(&mut at_desk, &mut at_laptop);
    knows(&mut at_laptop, &project);
    let laptop_id = at_laptop.welcome.node.clone();
    let planned = |client: &mut Client| {
        let planned = plan(client, &project.id, &laptop_id);
        planned.map(drop).map_err(|error| error.to_string())
    };
    for (package, why) in [
        ("misspelled", "a function 'recieve'"),
        ("failed", NO_POLICY),
        ("busy", NO_POLICY),
        ("parent", NO_LUCK),
        ("idle", NO_POLICY),
    ] {
        laptop.compose(&format!(
            "return {{ replace = {{ ['transfer-policy'] = '{package}' }}, grants = {{ ['transfer-policy'] = {{ {GRANT} }} }} }}"
        ));
        let refused = planned(&mut at_laptop).unwrap_err();
        assert!(refused.contains(why), "{package}: {refused}");
    }

    let added = |package: &str| {
        format!(
            "return {{ add = {{ {{ id = 'extra', package = '{package}' }} }}, grants = {{ extra = {{ {GRANT} }} }} }}"
        )
    };
    laptop.compose(&added("parent"));
    let refused = planned(&mut at_laptop).unwrap_err();
    assert!(refused.contains(NO_LUCK), "{refused}");
    laptop.compose(&added("failed"));
    at_laptop
        .request::<Value>(&Request::ReloadPlugins {})
        .unwrap();
    wait_until(&mut at_laptop, |client| {
        let info: PluginsInfo = client.request(&Request::ListPlugins {}).unwrap();
        let mut said = info
            .entries
            .into_iter()
            .filter_map(|entry| entry.diagnostic);
        said.any(|said| said.contains(NO_LUCK))
    });
    let refused = planned(&mut at_laptop).unwrap_err();
    assert!(refused.contains(NO_LUCK), "{refused}");
    laptop.compose(&added("idle"));
    planned(&mut at_laptop).unwrap();
    drop((at_desk, at_laptop));
    desk_up.stop();
    laptop_up.stop();
}

/// Files with holes are as big as they say.
#[test]
fn transfer_guards_ask_before_more_than_a_gigabyte() {
    let (desk, laptop) = (Machine::new(), Machine::new());
    let (desk_up, mut at_desk) = desk.up();
    let (laptop_up, mut at_laptop) = laptop.up();
    let folder = desk.folder("app");
    let project = add(&mut at_desk, &folder).unwrap();
    join(&mut at_desk, &mut at_laptop);
    knows(&mut at_laptop, &project);
    let laptop_id = at_laptop.welcome.node.clone();
    let big = fs::File::create(format!("{folder}/big")).unwrap();
    for (bytes, asks) in [(1 << 30, false), ((1 << 30) + 1, true)] {
        big.set_len(bytes).unwrap();
        let planned = plan(&mut at_laptop, &project.id, &laptop_id).unwrap();
        assert_eq!((planned.bytes, planned.confirm.is_some()), (bytes, asks));
    }
    drop((at_desk, at_laptop));
    desk_up.stop();
    laptop_up.stop();
}
