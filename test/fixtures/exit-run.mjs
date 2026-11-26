// Child process for exit.test.ts. Usage: node exit-run.mjs <mode>; gateway settings come from CLEQ_* env.
import { CleqClient } from "../../build/esm/index.js";

const mode = process.argv[2];
const c = new CleqClient({ handleExit: mode !== "nohandle" });
if (mode === "nohandle") {
  const n = (e) => process.listenerCount(e);
  console.log(JSON.stringify([n("beforeExit"), n("SIGTERM"), n("SIGINT")]));
  process.exit(0);
}
for (const m of ["a", "b", "c"]) c.log({ level: "info", message: m });
const keep = mode === "beforeexit" ? null : setInterval(() => {}, 1000); // keep alive until signalled
if (mode === "handler") {
  process.on("SIGTERM", () => {
    console.log("app-handler");
    setTimeout(() => process.exit(0), 200);
  });
}
if (mode === "handler-idle") {
  // App handler that only stops its own work; the process must end once the client gives up.
  process.on("SIGTERM", () => clearInterval(keep));
}
console.log("ready");
