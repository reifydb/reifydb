// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { Children, cloneElement, type ButtonHTMLAttributes, forwardRef, type ReactElement } from "react";

type ButtonVariant = "primary" | "secondary" | "ghost" | "danger" | "destructive" | "link";
type ButtonSize = "sm" | "md" | "lg" | "icon";

const variantStyles: Record<ButtonVariant, string> = {
  primary: "bg-action text-on-action border-action hover:opacity-85",
  secondary: "bg-bg-secondary text-text-primary border-border-default hover:bg-bg-tertiary",
  ghost: "text-text-secondary border-transparent hover:bg-bg-tertiary hover:text-text-primary",
  danger: "bg-status-error/10 text-status-error border-status-error/30 hover:bg-status-error/20",
  destructive: "bg-status-error text-bg-primary border-status-error hover:opacity-85",
  link: "text-text-primary border-transparent underline underline-offset-4 decoration-text-muted hover:decoration-current",
};

const sizeStyles: Record<ButtonSize, string> = {
  sm: "h-11 pointer-fine:h-8 px-3 text-xs gap-1.5",
  md: "h-11 pointer-fine:h-9 px-4 text-sm gap-2",
  lg: "h-11 px-6 text-sm gap-2",
  icon: "h-11 w-11 pointer-fine:h-9 pointer-fine:w-9 p-0",
};

export interface ButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  variant?: ButtonVariant;
  size?: ButtonSize;
  asChild?: boolean;
}

export const Button = forwardRef<HTMLButtonElement, ButtonProps>(
  ({ variant = "primary", size = "md", className = "", children, disabled, asChild = false, ...props }, ref) => {
    const look = `inline-flex items-center justify-center font-mono font-semibold
          rounded-sm border
          focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-action
          disabled:pointer-events-none disabled:opacity-50
          ${variantStyles[variant]} ${sizeStyles[size]} ${className}`;

    if (asChild) {
      const child = Children.only(children) as ReactElement<{ className?: string }>;
      return cloneElement(child, { className: `${look} ${child.props.className ?? ""}`.trim() });
    }

    return (
      <button ref={ref} className={look} disabled={disabled} {...props}>
        {children}
      </button>
    );
  },
);

Button.displayName = "Button";
