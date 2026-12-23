# ORM++ Lasttest mit vielen Clients

`examples/bench` misst einen einzelnen Client. Dieses Programm misst, was bei
**vielen gleichzeitigen Benutzern** übrig bleibt: Clients mehrerer Tenants,
verteilt auf App-Instanzen mit je eigenem Verbindungspool, lesen und schreiben
gemischt.

```sh
# Einmal Tenants anlegen und Tabelle füllen:
go run ./examples/load -postgres "postgres://orm:orm@localhost:5433/orm" -fill

# Last in Stufen:
go run ./examples/load -postgres "postgres://orm:orm@localhost:5433/orm" \
    -clients 16,64,256,1000

# Cluster: alle Knoten in die DSN, damit sich die Verbindungen verteilen:
go run ./examples/load -yugabyte "postgres://yugabyte@a:5433,b:5433,c:5433/orm" \
    -instances 5 -clients 1000,5000
```

| Flag | Bedeutung | Vorgabe |
|---|---|---|
| `-clients` | Stufen gleichzeitiger Clients | `16,64,256,1000` |
| `-instances` | App-Instanzen mit eigenem Pool | `1` |
| `-mix` | Anteile von `get`, `list`, `insert`, `update`, `insertmany` | `get=70,list=10,insert=10,update=10` |
| `-think` | mittlere Pause eines Clients zwischen zwei Aufrufen | `0` |
| `-sealed` | Model mit `orm.Verified` | aus |
| `-duration`, `-warmup` | Messzeit und Anlauf je Stufe | `10s`, `3s` |

Ohne `-think` ruft jeder Client sofort wieder auf: Das zeigt die Obergrenze.
Mit `-think 1s` verhalten sich die Clients wie Menschen vor einer Oberfläche.

Das Programm gehört auf einen eigenen Rechner. Nähert sich die Spalte
„CPU Last“ der Zahl seiner Kerne mal 100 %, misst es sich selbst.
