Transmission protocol — simple client/server with shared helpers

This repository implements a small reliable transmission protocol exercise with a `client` and a `server` program and a shared helper library under `lib/`.

Quick start
- Build both programs:

```bash
make
```
- Run the server and client (in separate terminals):

```bash
./server
./client
```

What is in `lib/`
- `lib/libcommon.cpp`: common utilities used by both `client` and `server` (logging, shared helpers and small protocol helpers).
- `lib/libsend.cpp`: sending-side helpers used by the `client` to build and transmit frames/packets.
- `lib/librecv.cpp`: receiving-side helpers used by the `server` to parse and acknowledge frames/packets.
- `lib/include/` (headers): public headers for the shared code (`lib.h`, `protocol.h`, `utils.h`).

How the shared code is built and linked
- The `Makefile` compiles each `.cpp` source into `.o` object files using the include path `-I lib/include`.
- The important Makefile details:

	- Sources are listed in `SOURCES` and compiled to object files with the pattern rule `%.cpp -> %.o`.
	- Objects for the shared code (`lib/libcommon.o`, `lib/libsend.o`, `lib/librecv.o`) are linked into the final `client` and `server` binaries.
	- The Makefile uses `-fPIC` when compiling objects and passes include paths via `INCPATHS` so the headers in `lib/include/` are visible.

Why this layout works with `client` and `server`
- Keeping shared code in `lib/` and headers in `lib/include/` keeps the protocol implementation reusable and separate from application logic.
- The `client.cpp` links with `lib/libsend.o` and `lib/libcommon.o` so it only pulls the sending helpers it needs.
- The `server.cpp` links with `lib/librecv.o` and `lib/libcommon.o` so it only pulls the receiving helpers it needs.

Notes and extras
- `checker/` contains test utilities and sample input files under `checker/tests/` you can use to exercise the programs (for example `gameofthrones.txt`, `hello.txt`, etc.).
- To clean build artifacts run:

```bash
make clean
```
