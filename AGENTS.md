# Retail AI repository guidance

- Update relevant Markdown in the same change as code, job or pipeline settings, deployment steps, dashboard or app behavior, data contracts, or operating limits. Check notebook documentation cells where they describe the same changed behavior.
- Verify the docs against the implementation and available run evidence. Distinguish local tests, GitHub validation, live deployment, successful runs, and ready model registrations. Record which stage is pending or skipped when applicable.
- Keep workspace credentials out of source and docs. Refer to environment variable names and existing resource IDs where needed.
