use crate::Result;
use crossterm::{
    cursor,
    event::{self, Event, KeyCode, KeyEventKind, KeyModifiers},
    execute, terminal,
};
use std::{
    collections::BTreeMap,
    io::{self, IsTerminal, Write},
    time::{Duration, Instant},
};
use wave::{Client, Config};
struct Console;
impl Drop for Console {
    fn drop(&mut self) {
        let _ = execute!(io::stdout(), cursor::Show, terminal::LeaveAlternateScreen);
        let _ = terminal::disable_raw_mode();
    }
}
type Stats = BTreeMap<String, (u64, u128)>;
fn show(stats: &Stats, bytes: bool, interactive: bool) -> io::Result<()> {
    let mut rows: Vec<_> = stats.iter().collect();
    rows.sort_by(|(_, left), (_, right)| {
        if bytes {
            right.1.cmp(&left.1)
        } else {
            right.0.cmp(&left.0)
        }
    });
    let mut out = io::stdout().lock();
    let (width, height) = if interactive {
        execute!(
            out,
            cursor::MoveTo(0, 0),
            terminal::Clear(terminal::ClearType::All)
        )?;
        terminal::size()?
    } else {
        (120, 65535)
    };
    let space = usize::from(width.saturating_sub(33)).max(5);
    writeln!(out, "{:<space$} {:>12} {:>16}\r", "topic", "count", "bytes")?;
    for (name, (count, size)) in rows.into_iter().take(usize::from(height.saturating_sub(3))) {
        let safe: String = name
            .chars()
            .filter(|c| !c.is_control())
            .take(space)
            .collect();
        writeln!(out, "{safe:<space$} {count:>12} {size:>16}\r")?;
    }
    if interactive {
        write!(
            out,
            "s: sort ({})   q: quit",
            if bytes { "bytes" } else { "count" }
        )?;
    }
    out.flush()
}
pub(super) fn run(cfg: &Config, filter: &str, once: bool) -> Result<()> {
    let mut client = Client::connect(cfg)?;
    client.subscribe_bulk(&filter.split(',').collect::<Vec<_>>())?;
    let interactive = !once && io::stdout().is_terminal() && io::stdin().is_terminal();
    let _guard = if interactive {
        terminal::enable_raw_mode()?;
        let guard = Console;
        execute!(io::stdout(), terminal::EnterAlternateScreen, cursor::Hide)?;
        Some(guard)
    } else {
        None
    };
    let (tx, rx) = rtsc::channel_bounded!(4096);
    std::thread::spawn(move || {
        loop {
            let event = client.recv().map(|m| (m.topic, m.payload.len()));
            let failed = event.is_err();
            if tx.send(event).is_err() || failed {
                break;
            }
        }
    });
    let mut stats = Stats::new();
    let mut bytes = false;
    let mut last = Instant::now();
    let mut keys = last;
    if interactive {
        show(&stats, bytes, true)?;
    }
    loop {
        match rx.recv_timeout(Duration::from_millis(50)) {
            Ok(event) => {
                let (name, len) = event?;
                let entry = stats.entry(name).or_default();
                entry.0 += 1;
                entry.1 += len as u128;
                if once {
                    show(&stats, false, false)?;
                    return Ok(());
                }
            }
            Err(rtsc::Error::Timeout) => (),
            Err(err) => return Err(err.into()),
        }
        let mut refresh = last.elapsed() >= Duration::from_secs(1);
        if interactive && keys.elapsed() >= Duration::from_millis(40) {
            keys = Instant::now();
            if event::poll(Duration::ZERO)? {
                match event::read()? {
                    Event::Key(key) if key.kind == KeyEventKind::Press => match key.code {
                        KeyCode::Char('q') | KeyCode::Esc => return Ok(()),
                        KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                            return Ok(());
                        }
                        KeyCode::Char('s') => {
                            bytes = !bytes;
                            refresh = true;
                        }
                        _ => (),
                    },
                    Event::Resize(..) => refresh = true,
                    _ => (),
                }
            }
        }
        if refresh && !once {
            show(&stats, bytes, interactive)?;
            last = Instant::now();
        }
    }
}
