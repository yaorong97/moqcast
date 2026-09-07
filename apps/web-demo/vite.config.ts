import basicSsl from "@vitejs/plugin-basic-ssl";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [basicSsl()],
  resolve: {
    alias: {
      "@moqcast/web-sdk": new URL("../../packages/web-sdk/src/index.ts", import.meta.url).pathname,
    },
  },
  server: {
    host: "127.0.0.1",
    port: 5173,
    https: false,
  },
});

