// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";
import { Container } from "../container/container.js";
import { Frame } from "../frame/frame.js";

export interface PageHeroProps {
  eyebrow?: string;
  title: ReactNode;
  subtitle?: ReactNode;
  scene?: ReactNode;
  children?: ReactNode;
}

export function PageHero({ eyebrow, title, subtitle, scene, children }: PageHeroProps) {
  return (
    <section className="bg-bg-primary">
      <Container className={`pt-[clamp(32px,5vw,56px)] ${scene ? "" : "pb-[clamp(8px,2vw,16px)]"}`}>
        <Frame legend={eyebrow}>
          <h1 className="max-w-[52rem] text-[clamp(30px,4vw,52px)] font-extrabold leading-[1.02] tracking-[-0.01em] text-text-primary mb-4 text-balance">
            {title}
          </h1>

          {subtitle && <p className="max-w-[48rem] text-text-secondary text-lg">{subtitle}</p>}

          {children && (
            <div className="mt-9 flex flex-col sm:flex-row items-start sm:items-center justify-start gap-4">
              {children}
            </div>
          )}
        </Frame>
      </Container>

      {scene && <div className="mt-10 sm:mt-12">{scene}</div>}
    </section>
  );
}
