use std::io;

use rs_arrow_ipc_stream_count::BasicCount;

fn main() -> io::Result<()> {
    BasicCount::stdin2count2stdout()
}
