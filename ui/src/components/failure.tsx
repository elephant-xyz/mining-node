import { Component, type ReactNode } from "react";
import { Page } from "@/components/shell";
import { Button } from "@/components/ui/button";

/** Keeps the band and the other pages working when one page cannot be drawn. */
export class Failure extends Component<
  { children: ReactNode },
  { error: Error | null }
> {
  state = { error: null as Error | null };
  static getDerivedStateFromError(error: Error) {
    return { error };
  }
  render() {
    const { error } = this.state;
    if (!error) return this.props.children;
    return (
      <Page title="This Page Failed">
        <p className="mb-3 font-mono text-xs text-muted-foreground">
          {error.message}
        </p>
        <Button size="sm" onClick={() => location.reload()}>
          Reload
        </Button>
      </Page>
    );
  }
}
