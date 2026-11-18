import js from "@eslint/js";
import { defineConfig, globalIgnores } from "eslint/config";
import globals from "globals";
import tseslint from "typescript-eslint";

export default defineConfig(
  globalIgnores(["**/dist/", "**/artifacts/", "packages/web-sdk/src/generated/"]),
  {
    files: ["**/*.{js,mjs,cjs,ts}"],
    extends: [js.configs.recommended],
    rules: { eqeqeq: "error" },
  },
  {
    files: ["**/*.ts"],
    extends: [tseslint.configs.recommendedTypeChecked],
    languageOptions: {
      parserOptions: {
        projectService: true,
        tsconfigRootDir: import.meta.dirname,
      },
    },
    rules: {
      "@typescript-eslint/no-for-in-array": "error",
      "@typescript-eslint/no-unused-vars": ["error", { argsIgnorePattern: "^_" }],
    },
  },
  {
    // These unused declarations are compile-time assertions, not runtime tests.
    files: ["packages/web-sdk/test/protocol-types.ts"],
    rules: { "@typescript-eslint/no-unused-vars": "off" },
  },
  {
    files: ["**/*.{mjs,cjs}"],
    languageOptions: { globals: globals.node },
    rules: { "no-unused-vars": ["error", { ignoreRestSiblings: true }] },
  },
  {
    files: [
      "**/public/env.js",
      "apps/web-demo/test/e2e/**/*.mjs",
      "apps/web-demo/test/support/configure-page.mjs",
    ],
    languageOptions: { globals: globals.browser },
  },
  {
    files: ["apps/web-demo/public/*-worklet.js"],
    languageOptions: {
      globals: {
        AudioWorkletProcessor: "readonly",
        currentFrame: "readonly",
        currentTime: "readonly",
        registerProcessor: "readonly",
        sampleRate: "readonly",
      },
    },
  },
);
