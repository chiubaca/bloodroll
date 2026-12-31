import * as Alchemy from "alchemy";
import * as State from "alchemy/State";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Effect from "effect/Effect";
import Bloodroll from "./src/worker.ts";

export default Alchemy.Stack(
  "BloodrollLocal",
  {
    providers: Cloudflare.providers(),
    state: State.localState(),
  },
  Effect.gen(function* () {
    const worker = yield* Bloodroll;
    return { url: worker.url };
  }),
);
