# Connected in Crisis: MeshCore-prototype

Dit prototype onderzoekt hoe één crisisbericht via MeshCore naar meerdere informatiepunten kan worden verstuurd en hoe beheer per punt kan zien welke berichtversie is verwerkt. De communicatie loopt via LoRa, zonder dat de informatiepunten internet of een mobiel netwerk nodig hebben.

## Werking

Beheer verstuurt één bericht met een versienummer via een gedeeld privégroepskanaal. Elk informatiepunt slaat een nieuwe versie lokaal op en stuurt een rechtstreeks bericht (DM) terug naar beheer. De terugmelding bevat het puntnummer, de berichtversie en de status.

Elk informatiepunt wacht vanaf ontvangst een vooraf ingestelde tijd voordat het terugstuurt. Punt 001 wacht 10 seconden, punt 002 12 seconden, enzovoort. Zo zenden de punten niet allemaal tegelijk terug. Als beheer geen bevestiging ontvangt, blijft de status van het punt `unknown`.

## Bestanden

- `management_node.py`: verstuurt groepsberichten en houdt de terugmeldingen per informatiepunt en versie bij.
- `info_point.py`: ontvangt een crisisbericht, slaat het lokaal op en verstuurt de terugmelding.
- `setup_provisioning.py`: stelt het privégroepskanaal in en maakt het register met gevonden informatiepunten aan.

## Lokaal draaien

Gebruik Python 3.11 of nieuwer, de [MeshCore Python-library](https://github.com/meshcore-dev/meshcore_py) en MeshCore-companionradio’s via USB. Pas de seriële poorten en puntnummers aan voor je eigen opstelling. Stel vóór provisioning lokaal `MESHCORE_CHANNEL_SECRET_HEX` in met dezelfde kanaalsleutel op alle radio’s. Neem die sleutel niet op in Git.

## Status

De berichtstroom is getest met gesimuleerde radio’s. Het informatiepunt toont het bericht in de terminal; een e-paperscherm is nog niet aangesloten op deze code. De test bevestigt dus de berichtstroom, niet de werking met fysieke radio’s of het scherm.

De Git-geschiedenis is achteraf opgebouwd uit opgeslagen versies. De datums bij de versiecommits volgen de opgegeven opslagmomenten.
