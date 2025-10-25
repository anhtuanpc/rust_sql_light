use sqlite_light::engine::SqlEngine;
use std::env;

fn main() -> std::io::Result<()> {
    let data_dir = env::current_dir()?.join("data");
    let mut engine = SqlEngine::new(data_dir)?;
    engine.run_repl()
}