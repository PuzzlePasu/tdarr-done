# Tdarr fertig

Übersicht aller von Tdarr konvertierten Dateien. Greift nur lesend auf Tdarr zu.
Für Folgen, die auf DTS warten, kann sie in Sonarr eine neue Suche starten, per Knopf oder automatisch.

## Installation auf Unraid (Terminal)

GitHub baut das Image bei jeder Änderung auf `main`. Ist es privat, einmalig anmelden
(GitHub-Token mit dem Recht `read:packages` als Passwort): `docker login ghcr.io -u PuzzlePasu`

```
install -d -o 99 -g 100 /mnt/user/appdata/tdarr-done/data
docker run -d --name tdarr-done --restart unless-stopped \
  --network dockernet --user 99:100 -p 8095:8095 \
  -e TZ=Europe/Berlin -e TDARR_URL=http://DEINE-TDARR-IP:8265 \
  -v /mnt/user/appdata/tdarr-done/data:/data \
  ghcr.io/puzzlepasu/tdarr-done:latest
```

Danach `http://<UNRAID-IP>:8095` öffnen. IP und API-Key gehören nicht in dieses Repo.

## Einstellungen

| Variable | Standard | Bedeutung |
|---|---|---|
| TDARR_URL | | Adresse von Tdarr |
| TDARR_API_KEY | leer | nur bei aktiver Tdarr-Anmeldung |
| SYNC_MINUTES | 15 | Abstand der Abgleiche |
| WAIT_DAYS | 100 | wie `maxDays` im Flow |
| ONLY_GERMAN | true | wie `onlyGerman` im Flow |
| SONARR_URL | leer | Adresse von Sonarr, z. B. `http://UNRAID-IP:8989` |
| SONARR_API_KEY | leer | Sonarr > Settings > General |
| SEARCH_AFTER_DAYS | 95 | nach so vielen Wartetagen einmal automatisch suchen, 0 = nur per Knopf |
| DISCORD_WEBHOOK_URL | leer | Webhook des Discord-Kanals für Meldungen. Geheim halten |
| NOTIFY_DAYS | 3 | so viele Tage vor Ablauf der Frist melden |
| TARGET_VIDEO / TARGET_AUDIO | av1 / opus | woran eine fertige Datei erkannt wird |

## Woher die Einordnung kommt

1. Meldungen der „Warte auf DTS“-Knoten im Tdarr-Job-Log. Ihr Wortlaut darf nicht geändert werden.
2. Tonspuren, die sich die Übersicht vor der Konvertierung gemerkt hat.
3. Tonspuren der Quelle aus der ffmpeg-/HandBrake-Ausgabe im Job-Log.

Fehlt alles, steht die Datei unter „Quelle unbekannt“.

Passt etwas nicht: `http://<UNRAID-IP>:8095/api/diagnose` zeigt, was Tdarr liefert (enthält Dateinamen, aber keinen API-Key).

Die Seite hat keine Anmeldung und gehört deshalb nur ins Heimnetz.

## Suche in Sonarr

Sonarr lädt nur, was im Profil als Upgrade zählt. Warten mehrere Folgen einer Staffel, sucht die Automatik die ganze Staffel,
höchstens 5 Suchen je Abgleich. Die Serie wird über den Namen ihres Ordners zugeordnet. Filme werden nicht gesucht.

## Meldung per Discord

Kurz vor Ablauf der Frist meldet die Übersicht Folgen und Filme, die noch keinen HD-Ton haben, einmal je Wartezeit.
Den Webhook legst du in Discord unter Kanal bearbeiten > Integrationen > Webhooks an. Der Knopf „Discord testen“ prüft ihn.

## Aktualisieren

`docker pull ghcr.io/puzzlepasu/tdarr-done:latest`, dann `docker rm -f tdarr-done` und den `docker run`-Befehl erneut ausführen.
Der Verlauf liegt in `data/` und bleibt erhalten.
