use super::{Bytes, Reply, eq, integer};
use std::fmt::Write;

fn size(args: &[Bytes], index: usize, default: usize, max: i64) -> Result<usize, &'static str> {
    args.get(index)
        .map(|v| integer(v).map(|x| x.clamp(1, max) as usize))
        .transpose()
        .map(|n| n.unwrap_or(default))
}

fn draw(version: i64, args: &[Bytes], seed: u64) -> Result<String, &'static str> {
    let mut out = String::new();
    match version {
        5 => {
            let width = size(args, 0, 66, 1000)?;
            let across = size(args, 1, 8, 200)?;
            let down = size(args, 2, 12, 200)?;
            let height = (width * down / (2 * across)).clamp(1, 1000);
            for row in 0..height {
                for col in 0..width {
                    let x = (col * across * 16 / width) % 16;
                    let y = (row * down * 16 / height) % 16;
                    let d = x.abs_diff(8) + y.abs_diff(8);
                    out.push(match d {
                        6..=7 => '◆',
                        2..=4 => '·',
                        _ => ' ',
                    });
                }
                out.push('\n');
            }
        }
        6 => {
            let width = size(args, 0, 80, 1000)?;
            let height = size(args, 1, 20, 1000)?;
            for row in (0..height).rev() {
                for col in 0..width {
                    let block = (col / 7) as u64;
                    let roof = (seed ^ block.wrapping_mul(0x9e3779b97f4a7c15)).rotate_left(13);
                    out.push(if row > (roof % height as u64) as usize {
                        ' '
                    } else if col % 7 == 6 {
                        '░'
                    } else if col % 2 == row % 3 {
                        '▪'
                    } else {
                        '▓'
                    });
                }
                out.push('\n');
            }
        }
        8 => {
            let lines = if args.first().is_some_and(|v| eq(v, b"IT")) {
                [
                    "     ☼\n  /\\   /\\\n /  \\_/  \\\n ~~~   ~~~\n",
                    "   ☽\n    /\\\n   /  \\   /\\\n ~~~~~~~~   ~~\n",
                ]
            } else {
                [
                    "A key in the stream\ncircles back under the bridge.\nThe lock has moved on.\n",
                    "The last train departs.\nOn the board its time remains\nfor one more minute.\n",
                ]
            };
            out.push_str(lines[seed as usize % lines.len()]);
        }
        _ => {}
    }
    writeln!(
        out,
        "RIVET {} (Redis ver. 8.0.0)",
        env!("CARGO_PKG_VERSION")
    )
    .unwrap();
    Ok(out)
}

pub(super) fn render(args: &[Bytes]) -> Result<Reply, &'static str> {
    let (version, options) = match args {
        [flag, ver, rest @ ..] if eq(flag, b"VERSION") => (integer(ver)?, rest),
        _ => (8, args),
    };
    let seed = getrandom::u64().map_err(|_| "ERR random source unavailable")?;
    Ok(Reply::Verbatim(
        *b"txt",
        draw(version, options, seed)?.into(),
    ))
}
