// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { withRouter } from "../../../.storybook/router.js";
import { Breadcrumbs } from "./breadcrumbs.js";

const meta = {
  title: "Components/Breadcrumbs",
  component: Breadcrumbs,
  decorators: [withRouter("/builder/keys/new")],
  tags: ["autodocs"],
  args: { items: [{ label: "Builder", href: "/builder" }, { label: "Keys", href: "/builder/keys" }, { label: "New key" }] },
} satisfies Meta<typeof Breadcrumbs>;

export default meta;
type Story = StoryObj<typeof meta>;

export const ThreeLevels: Story = {};

export const LongOnPhone: Story = {
  globals: { viewport: { value: "phone" } },
  args: { items: [{ label: "Builder", href: "/builder" }, { label: "A project with a rather long name", href: "/a" }, { label: "An equally long page name at the end" }] },
};
