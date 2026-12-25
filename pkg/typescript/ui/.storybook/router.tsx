// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Decorator } from "@storybook/react-vite";
import { useState } from "react";
import { LinkProvider, type AppLinkProps } from "../src/components/link/index.js";

export function withRouter(start: string): Decorator {
  return function Router(Story) {
    const [path, setPath] = useState(start);
    const [Link] = useState(() => ({ href, onClick, ...rest }: AppLinkProps) => (
      <a
        {...rest}
        href={href}
        onClick={(event) => {
          event.preventDefault();
          onClick?.();
          setPath(href);
        }}
      />
    ));
    return (
      <LinkProvider link={Link} path={path}>
        <Story />
      </LinkProvider>
    );
  };
}
