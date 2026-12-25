import { UploadIcon } from "lucide-react";
import { useRef, useState } from "react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Spinner } from "@/components/ui/spinner";
import type { Imported, ImportFile } from "../../shared/requests.ts";
import { api, refresh, type Refused } from "@/lib/api";

const STATE: Record<ImportFile["state"], string> = {
  new: "New",
  changed: "Changed",
  same: "No change",
  invalid: "Cannot be used",
};
const pathOf = (name: string) =>
  name ? `counties/${name}.yaml` : "config.yaml";

/** Shows what a ZIP or YAML file would change before anything is written. */
export function ImportFiles() {
  const input = useRef<HTMLInputElement>(null);
  const [file, setFile] = useState<File | null>(null);
  const [found, setFound] = useState<Imported>({ etag: "", files: [] });
  const [chosen, setChosen] = useState<string[]>([]);
  const [busy, setBusy] = useState(false);
  const failed = (e: unknown) => {
    const { message, pending } = e as Refused;
    toast[pending ? "info" : "error"](pending ? "Sent" : "Nothing imported", {
      description: message,
      duration: 15_000,
    });
  };

  const preview = async (picked: File) => {
    setBusy(true);
    try {
      const answer = await api.import(picked);
      setFound(answer);
      setChosen(
        answer.files
          .filter((f) => f.state === "new" || f.state === "changed")
          .map((f) => f.name),
      );
      setFile(picked);
    } catch (e) {
      failed(e);
    }
    setBusy(false);
  };
  const write = async () => {
    setBusy(true);
    try {
      await api.import(file!, { names: chosen, etag: found.etag });
      toast.success(
        `${chosen.length} ${chosen.length === 1 ? "file" : "files"} imported`,
        { description: "Apply each one when you are ready." },
      );
      setFile(null);
      await refresh();
    } catch (e) {
      failed(e);
    }
    setBusy(false);
  };

  return (
    <>
      <input
        ref={input}
        type="file"
        accept=".zip,.yaml,.yml"
        aria-label="Settings to import"
        className="sr-only"
        tabIndex={-1}
        onChange={(e) => {
          const picked = e.target.files?.[0];
          e.target.value = ""; // The same file can be picked again.
          if (picked) void preview(picked);
        }}
      />
      <Button
        variant="outline"
        size="sm"
        disabled={busy}
        onClick={() => input.current?.click()}
      >
        {busy && !file ? <Spinner /> : <UploadIcon aria-hidden="true" />}
        Import…
      </Button>
      <Dialog
        open={file !== null}
        onOpenChange={(open) => open || setFile(null)}
      >
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Import Settings</DialogTitle>
            <DialogDescription>
              Files are only written now. Nothing changes in mining until you
              apply them.
            </DialogDescription>
          </DialogHeader>
          <ul className="-mx-4 -mb-4 max-h-[min(20rem,calc(100dvh-14rem))] overflow-y-auto overscroll-contain border-t">
            {found.files.map(({ name, state, message }) => {
              const usable = state === "new" || state === "changed";
              return (
                <li key={name} className="border-b px-4 last:border-b-0">
                  <label className="flex items-start gap-3 py-2 pointer-coarse:py-3">
                    <Checkbox
                      className="mt-0.5"
                      disabled={!usable}
                      checked={chosen.includes(name)}
                      onCheckedChange={(on) =>
                        setChosen((all) =>
                          on ? [...all, name] : all.filter((n) => n !== name),
                        )
                      }
                    />
                    <span className="min-w-0 flex-1">
                      <span className="block truncate" translate="no">
                        {pathOf(name)}
                      </span>
                      {message ? (
                        <span className="block text-xs break-words text-destructive">
                          {message}
                        </span>
                      ) : null}
                    </span>
                    <span className="text-xs text-muted-foreground">
                      {STATE[state]}
                    </span>
                  </label>
                </li>
              );
            })}
          </ul>
          <DialogFooter>
            <Button variant="outline" onClick={() => setFile(null)}>
              Cancel
            </Button>
            <Button
              disabled={busy || !chosen.length}
              onClick={() => void write()}
            >
              {busy ? <Spinner /> : null}
              Import {chosen.length} {chosen.length === 1 ? "File" : "Files"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  );
}
