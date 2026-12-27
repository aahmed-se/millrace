// The only browser/Wasm ABI. Keep the server's JSON bytes intact for u64 counters.
export function renderer(wasm) {
  const encoder = new TextEncoder(), decoder = new TextDecoder("utf-8", {fatal:true});
  let capacity = 32768;
  return (request, snapshot) => {
    const bytes = encoder.encode('{"sample":' + snapshot + ',' + JSON.stringify(request).slice(1));
    const input = wasm.blood_alloc(bytes.length, 16);
    try {
      new Uint8Array(wasm.memory.buffer, input, bytes.length).set(bytes);
      for (;;) {
        const size = capacity;
        const output = wasm.blood_alloc(size, 16);
        try {
          const written = wasm.millrace_draw(input, bytes.length, output, size);
          if (!written || written > 16777216) throw Error("Invalid dashboard data");
          if (written > size) { capacity = written * 2; continue; }
          return JSON.parse(decoder.decode(new Uint8Array(wasm.memory.buffer, output, written)));
        } finally { wasm.blood_free(output, size); }
      }
    } finally { wasm.blood_free(input, bytes.length); }
  };
}
