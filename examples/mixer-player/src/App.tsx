import { useState } from "react";
import { invoke } from "@tauri-apps/api/core";
import tauriLogo from "@/assets/tauri.svg";
import { Button } from "@/components/ui/button";
import {
  Card,
  CardContent,
  CardDescription,
  CardFooter,
  CardHeader,
  CardTitle,
} from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";

function App() {
  const [name, setName] = useState("");
  const [greetMsg, setGreetMsg] = useState("");

  async function greet() {
    // Learn more about Tauri commands at https://tauri.app/develop/calling-rust/
    setGreetMsg(await invoke<string>("greet", { name }));
  }

  return (
    <main className="flex min-h-svh items-center justify-center p-6">
      <Card className="w-full max-w-sm">
        <CardHeader className="items-center text-center">
          <a href="https://tauri.app" target="_blank" className="mx-auto">
            <img
              src={tauriLogo}
              alt="Tauri logo"
              className="size-20 p-2 transition duration-700 hover:drop-shadow-[0_0_2em_#24c8db]"
            />
          </a>
          <CardTitle className="text-xl">Welcome to Tauri + React</CardTitle>
          <CardDescription>Click the Tauri logo to learn more about the framework</CardDescription>
        </CardHeader>

        <CardContent>
          <form
            id="greet-form"
            className="flex flex-col gap-2"
            onSubmit={(e) => {
              e.preventDefault();
              greet();
            }}
          >
            <Label htmlFor="greet-input">Name</Label>
            <div className="flex gap-2">
              <Input
                id="greet-input"
                value={name}
                onChange={(e) => setName(e.currentTarget.value)}
                placeholder="Enter a name..."
              />
              <Button type="submit">Greet</Button>
            </div>
          </form>
        </CardContent>

        {greetMsg && (
          <CardFooter>
            <p className="text-sm text-muted-foreground">{greetMsg}</p>
          </CardFooter>
        )}
      </Card>
    </main>
  );
}

export default App;
