import React from "react";

export type IconName =
  | "chevron-down"
  | "chevron-up"
  | "close"
  | "refresh"
  | "arrow-up"
  | "arrow-down"
  | "check"
  | "terminal"
  | "wallet"
  | "layers"
  | "activity"
  | "database"
  | "settings"
  | "alert-circle"
  | "info"
  | "plus"
  | "chevron-left"
  | "chevron-right"
  | "copy";

export type IconSize = 12 | 14 | 16;

export type IconProps = {
  name: IconName;
  size?: IconSize;
  className?: string;
};

/**
 * Unified 1.5px geometric SVG icon set (`viewBox="0 0 16 16"`).
 * Replaces all Unicode symbols and ad-hoc SVGs across the app.
 */
export default function Icon({ name, size = 16, className = "" }: IconProps) {
  const paths = (): React.ReactNode => {
    switch (name) {
      case "chevron-down":
        return <path d="M4 6l4 4 4-4" />;
      case "chevron-up":
        return <path d="M4 10l4-4 4 4" />;
      case "chevron-left":
        return <path d="M10 4l-4 4 4 4" />;
      case "chevron-right":
        return <path d="M6 4l4 4-4 4" />;
      case "copy":
        return (
          <>
            <rect x="5.5" y="5.5" width="8" height="8" rx="1.2" />
            <path d="M10.5 5.5V3.5a1 1 0 0 0-1-1h-6a1 1 0 0 0-1 1v6a1 1 0 0 0 1 1h2" />
          </>
        );
      case "close":
        return (
          <>
            <path d="M4 4l8 8" />
            <path d="M12 4l-8 8" />
          </>
        );
      case "refresh":
        return (
          <>
            <path d="M13.5 8a5.5 5.5 0 1 1-1.6-3.9" />
            <path d="M13.5 2.5v3h-3" />
          </>
        );
      case "arrow-up":
        return (
          <>
            <path d="M8 13V3" />
            <path d="M4.5 6.5L8 3l3.5 3.5" />
          </>
        );
      case "arrow-down":
        return (
          <>
            <path d="M8 3v10" />
            <path d="M4.5 9.5L8 13l3.5-3.5" />
          </>
        );
      case "check":
        return <path d="M3.2 8.2L6.5 11.5L12.8 4.8" />;
      case "terminal":
        return (
          <>
            <path d="M3 4.5L6.5 8L3 11.5" />
            <path d="M8 11.5h5" />
          </>
        );
      case "wallet":
        return (
          <>
            <rect x="2" y="3.5" width="12" height="9" rx="1.5" />
            <path d="M10.5 8h3.5" />
            <circle cx="11" cy="8" r="0.6" fill="currentColor" stroke="none" />
          </>
        );
      case "layers":
        return (
          <>
            <path d="M8 2.5L2 5.75L8 9l6-3.25L8 2.5z" />
            <path d="M2 8.5L8 11.75L14 8.5" />
            <path d="M2 11.25L8 14.5l6-3.25" />
          </>
        );
      case "activity":
        return <path d="M1.5 8h2.8l1.7-4.5L9.5 12.5L11.3 8h3.2" />;
      case "database":
        return (
          <>
            <ellipse cx="8" cy="4" rx="5" ry="2" />
            <path d="M3 4v8c0 1.1 2.2 2 5 2s5-.9 5-2V4" />
            <path d="M3 8c0 1.1 2.2 2 5 2s5-.9 5-2" />
          </>
        );
      case "settings":
        return (
          <>
            <circle cx="8" cy="8" r="2.2" />
            <path d="M8 2v1.5M8 12.5V14M2 8h1.5M12.5 8H14M3.8 3.8l1.1 1.1M11.1 11.1l1.1 1.1M12.2 3.8l-1.1 1.1M4.9 11.1l-1.1 1.1" />
          </>
        );
      case "alert-circle":
        return (
          <>
            <circle cx="8" cy="8" r="6" />
            <path d="M8 5v3.5" />
            <circle cx="8" cy="11" r="0.7" fill="currentColor" stroke="none" />
          </>
        );
      case "info":
        return (
          <>
            <circle cx="8" cy="8" r="6" />
            <path d="M8 7.5v3.5" />
            <circle cx="8" cy="5.2" r="0.7" fill="currentColor" stroke="none" />
          </>
        );
      case "plus":
        return (
          <>
            <path d="M8 3.5v9" />
            <path d="M3.5 8h9" />
          </>
        );
    }
  };

  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 16 16"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.5"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
      className={`shrink-0 ${className}`}
    >
      {paths()}
    </svg>
  );
}
