// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from 'react';
import { toCsv, toJson } from '../../format/copy';

interface CopyButtonsProps {
  data: Record<string, unknown>[];
}

export function CopyButtons({ data }: CopyButtonsProps): ReactNode {
  return (
    <>
      <button className="rdb-text-btn" onClick={() => navigator.clipboard.writeText(toCsv(data))}>copy csv</button>
      <button className="rdb-text-btn" onClick={() => navigator.clipboard.writeText(toJson(data))}>copy json</button>
    </>
  );
}
