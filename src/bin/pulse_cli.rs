//! Command-line client: runs a `.sql` file, or a REPL when no file is given.

use std::error::Error;
use std::io::Write;
use std::process::ExitCode;

use arrow::datatypes::SchemaRef;
use arrow::util::pretty::{pretty_format_batches, pretty_format_batches_with_schema};
use clap::Parser;
use tokio::io::{AsyncBufReadExt, BufReader};

use pulse::pulse_client::{ClientError, PulseClient, SqlResult};

#[derive(Parser, Debug)]
#[command(version, about = "PulseDB SQL client", long_about = None)]
struct Args {
    /// Node address, e.g. http://127.0.0.1:7001
    #[arg(long, default_value = "http://127.0.0.1:7001")]
    address: String,
    /// Run the statements in this file and exit; without it a REPL starts.
    #[arg(long)]
    sql_file: Option<String>,
}

#[tokio::main]
async fn main() -> Result<ExitCode, Box<dyn Error>> {
    let args = Args::parse();
    let client = PulseClient::connect(args.address).await?;

    match args.sql_file {
        Some(path) => {
            let sql =
                std::fs::read_to_string(&path).map_err(|e| format!("cannot read {path}: {e}"))?;
            Ok(match run(&client, &sql).await {
                Outcome::Ok => ExitCode::SUCCESS,
                Outcome::Failed | Outcome::Cancelled => ExitCode::FAILURE,
            })
        }
        None => {
            repl(&client).await?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

enum Outcome {
    Ok,
    Failed,
    Cancelled,
}

/// Runs `sql` and prints its results. Ctrl-C cancels it.
async fn run(client: &PulseClient, sql: &str) -> Outcome {
    tokio::select! {
        outcome = run_and_print(client, sql) => match outcome {
            Ok(()) => Outcome::Ok,
            Err(err) => {
                eprintln!("error: {err}");
                Outcome::Failed
            }
        },
        _ = tokio::signal::ctrl_c() => {
            eprintln!("cancelled");
            Outcome::Cancelled
        }
    }
}

async fn run_and_print(client: &PulseClient, sql: &str) -> Result<(), ClientError> {
    let mut results = client.execute(sql).await?;
    let mut printer = Printer::default();
    let res = loop {
        match results.message().await {
            Ok(Some(result)) => printer.print(result),
            Ok(None) => break Ok(()),
            Err(err) => break Err(err),
        }
    };
    printer.finish_result();
    res
}

/// Prints batches as tables as they arrive. A result with no batches is printed as an empty
/// table with its columns.
#[derive(Default)]
struct Printer {
    /// Schema of the current result, while none of its batches was printed.
    pending_schema: Option<SchemaRef>,
}

impl Printer {
    fn print(&mut self, result: SqlResult) {
        match result {
            SqlResult::Schema(schema) => {
                self.finish_result();
                self.pending_schema = Some(schema);
            }
            SqlResult::Batch(batch) => {
                self.pending_schema = None;
                match pretty_format_batches(&[batch]) {
                    Ok(table) => println!("{table}"),
                    Err(err) => eprintln!("error: cannot format batch: {err}"),
                }
            }
            SqlResult::Status(message) => {
                self.finish_result();
                println!("{message}");
            }
        }
    }

    fn finish_result(&mut self) {
        if let Some(schema) = self.pending_schema.take() {
            match pretty_format_batches_with_schema(schema, &[]) {
                Ok(table) => println!("{table}"),
                Err(err) => eprintln!("error: cannot format result: {err}"),
            }
        }
    }
}

/// Reads statements from stdin until EOF, `\q`, `quit` or `exit`. A statement runs once a line
/// ends with `;`. Ctrl-C clears the input being typed or cancels the running statement.
async fn repl(client: &PulseClient) -> Result<(), Box<dyn Error>> {
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut buffer = String::new();
    loop {
        print!(
            "{}",
            if buffer.is_empty() {
                "pulse> "
            } else {
                "    -> "
            }
        );
        std::io::stdout().flush()?;

        let line = tokio::select! {
            line = lines.next_line() => line?,
            _ = tokio::signal::ctrl_c() => {
                println!();
                buffer.clear();
                continue;
            }
        };
        let Some(line) = line else {
            println!();
            return Ok(());
        };
        let trimmed = line.trim();
        if buffer.is_empty() && matches!(trimmed, "\\q" | "quit" | "exit") {
            return Ok(());
        }
        if trimmed.is_empty() && buffer.is_empty() {
            continue;
        }
        buffer.push_str(&line);
        buffer.push('\n');
        if trimmed.ends_with(';') {
            let sql = std::mem::take(&mut buffer);
            run(client, &sql).await;
        }
    }
}
