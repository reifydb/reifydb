// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Preview } from "@storybook/react-vite";
import { expect } from "storybook/test";
import "../src/styles/index.css";

const preview: Preview = {
  parameters: {
    options: {
      storySort: {
        method: "alphabetical",
      },
    },
    backgrounds: { disable: true },
    viewport: {
      options: {
        phone: { name: "Phone", styles: { width: "360px", height: "740px" } },
        wide: { name: "Wide", styles: { width: "1920px", height: "900px" } },
        desktop: { name: "Desktop", styles: { width: "1280px", height: "800px" } },
      },
    },
    controls: {
      matchers: {
        color: /(background|color)$/i,
        date: /Date$/i,
      },
    },
  },

  globalTypes: {
    theme: {
      toolbar: {
        title: "Theme",
        icon: "mirror",
        items: [
          { value: "day", title: "Day" },
          { value: "night", title: "Night" },
        ],
        dynamicTitle: true,
      },
    },
  },

  initialGlobals: {
    theme: "night",
    viewport: { value: "desktop" },
  },

  decorators: [
    (Story, { globals }) => {
      document.documentElement.dataset.theme = globals.theme;
      return <Story />;
    },
  ],

  afterEach() {
    const page = document.documentElement;
    expect(page.scrollWidth, "the page must never scroll sideways").toBeLessThanOrEqual(page.clientWidth);
  },
};

export default preview;
