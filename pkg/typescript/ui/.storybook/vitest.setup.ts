// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { setProjectAnnotations } from "@storybook/react-vite";
import { beforeAll } from "vitest";
import * as preview from "./preview";

const annotations = setProjectAnnotations([preview]);

beforeAll(annotations.beforeAll);
