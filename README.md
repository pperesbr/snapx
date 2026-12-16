# snapx

Mantém em memória uma cópia sempre atualizada de dados de referência vindos de
qualquer origem (ClickHouse, Postgres, NetBox...). Usa só a biblioteca padrão.

```sh
go get github.com/pperesbr/snapx
```

## Uso

Escreva um `Source` no seu app, com as queries da origem:

```go
type DeviceSource struct{ db *sql.DB }

// Version é a consulta barata, feita a cada TTL.
func (s *DeviceSource) Version(ctx context.Context) (int64, error) {
	var v int64
	err := s.db.QueryRowContext(ctx, `SELECT max(updated_at_unix) FROM devices`).Scan(&v)
	return v, err
}

// Load carrega tudo. A versão é lida antes dos dados.
func (s *DeviceSource) Load(ctx context.Context) (map[string]Device, int64, error) {
	v, err := s.Version(ctx)
	if err != nil {
		return nil, 0, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT ip, name, site FROM devices`)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	m := make(map[string]Device)
	for rows.Next() {
		var ip string
		var d Device
		if err := rows.Scan(&ip, &d.Name, &d.Site); err != nil {
			return nil, 0, err
		}
		m[ip] = d
	}
	return m, v, rows.Err()
}
```

E ligue tudo na subida do serviço:

```go
devices := snapx.New("devices", &DeviceSource{db},
	snapx.WithTTL(30*time.Second),
	snapx.WithOnReload(func(i snapx.ReloadInfo) { /* métricas */ }),
)

var g snapx.Group
g.Add(devices) // e outros snapshots
if err := g.Start(ctx); err != nil { // bloqueia até a carga inicial
	log.Fatal(err)
}

d, ok := devices.Get("10.0.0.1") // sem lock
```

## Comportamento

- A cada TTL, `Version` é consultada; `Load` só roda se a versão mudou.
- Em caso de erro, os dados atuais são mantidos e o erro é logado.
- A atualização termina quando o `ctx` é cancelado.

## Cuidados ao escrever um Source

- `max(updated_at)` só percebe a remoção da linha mais recente: para as demais,
  use soft delete ou outra versão que também mude nas remoções.
- O pacote não impõe timeout: defina o seu nas consultas.
- Não altere o map depois de devolvê-lo.
