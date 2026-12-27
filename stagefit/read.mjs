import { parse, readLog } from "./model.mjs";
self.onmessage = async ({ data }) => {
  try {
    self.postMessage({ trace: parse(await readLog(data)) });
  } catch (err) {
    self.postMessage({ error: err.message });
  }
};
