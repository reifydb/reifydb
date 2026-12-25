// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { withRouter } from "../../../.storybook/router.js";
import { Footer } from "./footer.js";

const meta = {
  title: "Components/Footer",
  component: Footer,
  parameters: { layout: "fullscreen" },
  decorators: [withRouter("/")],
  tags: ["autodocs"],
  args: { brand: { name: "reifydb", href: "/" } },
} satisfies Meta<typeof Footer>;

export default meta;
type Story = StoryObj<typeof meta>;

export const Full: Story = {
  args: {
    text: "The database that runs your backend logic.",
    social: [{ label: "X", href: "https://x.com/reifydb", icon: <span>X</span> }],
    columns: [
      { title: "Product", items: [{ label: "Documentation", href: "/docs" }, { label: "Blog", href: "/blog" }] },
      { title: "Community", items: [{ label: "GitHub", href: "https://github.com/reifydb/reifydb" }] },
    ],
    bottom: [{ label: "License: Apache-2.0" }, { label: "2026 ReifyDB" }],
  },
};

export const Day: Story = { ...Full, globals: { theme: "day" } };
export const Phone: Story = { ...Full, globals: { viewport: { value: "phone" } } };
export const Small: Story = { args: { text: "Powered by ReifyDB" } };
