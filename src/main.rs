use std::io::Write;
use std::process::ExitCode;
use std::time::Duration;

use clap::error::{ContextKind, ContextValue, ErrorKind};
use clap::{CommandFactory, Parser};
use stateql::{Cli, Code, Command, Engine, Error, PipeMode, json_line, text};

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
            ) =>
        {
            let _ = error.print();
            return ExitCode::SUCCESS;
        }
        Err(error) => return finish(&Err(parse_error(&error)), false),
    };
    if cli.timeout_ms > LONG_TIMEOUT_MS && !cli.allow_long_timeout {
        return finish(&Err(long_timeout_error()), cli.text);
    }
    let engine = match Engine::open(&Engine::default_home()) {
        Ok(engine) => engine,
        Err(error) => return finish(&Err(error), cli.text),
    };
    let session_name = std::env::var("STQL_SESSION").unwrap_or_else(|_| "default".to_string());
    let mut session = match engine.session(&session_name) {
        Ok(session) => session,
        Err(error) => return finish(&Err(error), cli.text),
    };
    session.set_timeout(Duration::from_millis(cli.timeout_ms));
    stateql::spawn_watchdog();
    let notice = join_notices(
        engine.migration_notice().map(str::to_string),
        git_bash_notice(&cli.command),
    );
    let command = match &cli.profile {
        None => cli.command,
        Some(profile) => match session.with_profile(profile, cli.command) {
            Ok(command) => command,
            Err(mut error) => {
                error.notice = notice;
                return finish(&Err(error), cli.text);
            }
        },
    };
    session.set_notice(notice);
    let mode = match command {
        Command::Pipe {
            atomic: true,
            isolation,
            ..
        } => PipeMode::Atomic(isolation),
        Command::Pipe {
            continue_on_error: true,
            ..
        } => PipeMode::ContinueOnError,
        Command::Pipe { .. } => PipeMode::StopOnError,
        command => return finish(&session.run(command), cli.text),
    };
    // Not locked for the whole pipe: the watchdog thread must be able to print.
    let mut stdout = std::io::stdout();
    match session.pipe(std::io::stdin().lock(), &mut stdout, mode) {
        Ok(code) => ExitCode::from(code),
        Err(error) => finish(&Err(error), false),
    }
}

// A longer query can load a shared database for minutes, so the user must approve it.
const LONG_TIMEOUT_MS: u64 = 120_000;

fn long_timeout_error() -> Error {
    Error::invalid(format!(
        "--timeout-ms above {LONG_TIMEOUT_MS} needs --allow-long-timeout."
    ))
    .with_hint(
        "make the query smaller first (an indexed filter or a shorter range; check with EXPLAIN); add --allow-long-timeout only after the user approved it",
    )
}

fn join_notices(first: Option<String>, second: Option<String>) -> Option<String> {
    match (first, second) {
        (Some(first), Some(second)) => Some(format!("{first} {second}")),
        (first, second) => first.or(second),
    }
}

// Git Bash rewrites an argument that starts with / (for example /v1/users) into a Windows path
// before stql starts, so the query silently gets another value.
fn git_bash_notice(command: &Command) -> Option<String> {
    std::env::var_os("MSYSTEM")?;
    let params = match command {
        Command::Query { param, .. }
        | Command::Exec { param, .. }
        | Command::Filter { param, .. } => param,
        _ => return None,
    };
    let converted = params.iter().find(|value| has_drive_path(value))?;
    Some(format!(
        "--param \"{converted}\" looks like a path that Git Bash converted from a value that starts with /. If you meant the value with /, pass it as --params '[\"/...\"]'."
    ))
}

fn has_drive_path(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.windows(3).enumerate().any(|(start, window)| {
        let starts_word = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
        starts_word && window[0].is_ascii_alphabetic() && window[1] == b':' && window[2] == b'/'
    })
}

const REMOVED_NAMES: [(&str, &str); 6] = [
    ("--cache", "stql has no cache; remove --cache"),
    ("inspect", "use stql describe NAME"),
    ("object", "use stql describe NAME"),
    ("transaction", "use stql pipe --atomic"),
    ("plan", "use stql exec --expect-rows N"),
    ("apply", "use stql exec --expect-rows N"),
];

// Keeps the first paragraph of clap's error; its tips and usage block mislead agents.
fn parse_error(error: &clap::Error) -> Error {
    let rendered = error.render().to_string();
    let paragraph: Vec<&str> = rendered
        .lines()
        .take_while(|line| !line.trim().is_empty())
        .map(str::trim)
        .collect();
    let message = paragraph.join(" ");
    let message = message.strip_prefix("error: ").unwrap_or(&message);
    let rejected = [ContextKind::InvalidSubcommand, ContextKind::InvalidArg]
        .into_iter()
        .find_map(|kind| match error.get(kind) {
            Some(ContextValue::String(token)) => Some(token.split('=').next().unwrap_or_default()),
            _ => None,
        });
    let hint = REMOVED_NAMES
        .iter()
        .find(|(name, _)| Some(*name) == rejected)
        .map(|(_, hint)| (*hint).to_string())
        .or_else(|| usage_hint(error.kind(), &rendered))
        .unwrap_or_else(|| "stql help".to_string());
    Error::new(Code::InvalidCommand, message).with_hint(hint)
}

// Names what the rejected command accepts, so that no help call is necessary.
fn usage_hint(kind: ErrorKind, rendered: &str) -> Option<String> {
    let usage = rendered
        .lines()
        .find_map(|line| line.trim().strip_prefix("Usage: "))?;
    let mut root = Cli::command();
    root.build();
    let words: Vec<&str> = usage.split_whitespace().skip(1).collect();
    let mut command = &root;
    let mut path = vec!["stql"];
    let mut depth = 0;
    while let Some(subcommand) = words
        .get(depth)
        .and_then(|word| command.find_subcommand(word))
    {
        command = subcommand;
        path.push(subcommand.get_name());
        depth += 1;
    }
    if kind == ErrorKind::InvalidSubcommand {
        let names: Vec<&str> = command
            .get_subcommands()
            .map(clap::Command::get_name)
            .filter(|name| *name != "help")
            .collect();
        return Some(format!("commands: {}", names.join(", ")));
    }
    let usage = format!("usage: {} {}", path.join(" "), words[depth..].join(" "));
    let own_options: Vec<String> = command
        .get_arguments()
        .filter(|argument| !argument.is_global_set())
        .filter_map(clap::Arg::get_long)
        .filter(|long| !matches!(*long, "help" | "version"))
        .map(|long| format!("--{long}"))
        .collect();
    if own_options.is_empty() {
        return Some(usage);
    }
    Some(format!("{usage}; options: {}", own_options.join(" ")))
}

fn finish(result: &Result<stateql::Response, Error>, as_text: bool) -> ExitCode {
    let output = if as_text {
        text(result)
    } else {
        format!("{}\n", json_line(result))
    };
    let mut stdout = std::io::stdout().lock();
    let _ = stdout.write_all(output.as_bytes());
    let _ = stdout.flush();
    match result {
        Ok(_) => ExitCode::SUCCESS,
        Err(error) => ExitCode::from(error.code.exit_code()),
    }
}
