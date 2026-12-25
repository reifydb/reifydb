// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { useMemo } from "react";
import Prism from "prismjs";
import "prismjs/components/prism-json.js";
import "prismjs/components/prism-bash.js";
import "prismjs/components/prism-python.js";
import "prismjs/components/prism-javascript.js";
import "prismjs/components/prism-typescript.js";
import "prismjs/components/prism-rust.js";
import "prismjs/components/prism-go.js";
import "prismjs/components/prism-kotlin.js";
import { CopyButton } from "../copy-button/copy-button.js";

export interface CodeBlockProps {
  code: string;
  language?: string;
  showCopy?: boolean;
  className?: string;
}

export function CodeBlock({ code, language = "bash", showCopy = true, className = "" }: CodeBlockProps) {
  const highlightedHtml = useMemo(() => {
    if (code.length >= 50_000 || !Prism.languages[language]) return null;
    return Prism.highlight(code, Prism.languages[language], language);
  }, [code, language]);

  return (
    <div className={`group relative overflow-hidden rounded-sm border border-border-default bg-syntax-bg ${className}`}>
      {showCopy && (
        <div className="absolute right-2 top-2 opacity-0 group-hover:opacity-100">
          <CopyButton text={code} what="code" />
        </div>
      )}
      <pre className={`language-${language} !bg-syntax-bg !m-0`}>
        {highlightedHtml != null ? (
          <code className={`language-${language}`} dangerouslySetInnerHTML={{ __html: highlightedHtml }} />
        ) : (
          <code className={`language-${language}`}>{code}</code>
        )}
      </pre>
    </div>
  );
}
