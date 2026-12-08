# 🗜️ Google Drive Video Compressor Pro — VPS 24/7 (-90%)

Interface web complementar para rodar 24/7 em VPS com a missão de:

1. **Listar todos os arquivos** de uma pasta e subpastas do Google Drive (vídeos, PDFs, imagens, documentos e outros), exibindo inventário completo e estimativa de economia.
2. **Comprimir apenas os vídeos para ~90% menores** (alvo de 10% do tamanho original via `FFmpeg` H.265 / `libx265` + orçamento adaptativo de bitrate e resolução), mantendo PDFs e demais arquivos intactos.
3. **Auditar integralmente cada vídeo comprimido** antes e depois do upload:
   - Validação local com `ffprobe` (presença de vídeo e áudio, duração integral compatível com o original) + decodificação real dos segundos finais até `EOF` para garantir ausência de truncamento;
   - Reupload resumível na **mesma pasta ou subpasta** do arquivo original no Google Drive;
   - Verificação remota na API do Google Drive conferindo **existência, tamanho exato em bytes e hash MD5**;
   - Limpeza imediata dos arquivos temporários na VPS para nunca lotar o disco.
4. **Exclusão definitiva dos originais (`files().delete`) SOMENTE quando termina tudo**:
   - Durante toda a Fase 1, **nenhum arquivo original no Google Drive é apagado**;
   - A Fase 2 (exclusão definitiva) só inicia automaticamente quando **100% dos vídeos do lote** concluem compressão, reupload e auditoria MD5 com **zero erros**;
   - Antes de cada `DELETE` definitivo, o sistema reconfirma na API do Drive que o novo vídeo comprimido permanece íntegro.

---

## 🚀 Como Rodar na VPS (Docker)

O container usa a porta **`8001`** por padrão para coexistir sem conflito com o `DriveDownloader-VPS` (porta `8000`).

```bash
git clone https://github.com/BortoneA/compressor-google-vps.git
cd compressor-google-vps
chmod +x deploy_vps.sh
./deploy_vps.sh
```

---

## 🔑 Autenticação Google Drive

1. Abra o painel web e clique em **🔑 Conta Google**.
2. Envie o mesmo `credentials.json` (OAuth Desktop Client) usado no projeto do Baixador.
3. Clique em **Gerar Link de Login Google**, autorize o escopo completo do Drive (`https://www.googleapis.com/auth/drive`, necessário para excluir definitivamente arquivos originais que não foram criados pelo próprio app) e cole a URL `http://localhost/?code=...` de retorno.

---

## 🧪 Testes Automatizados

```bash
pytest -q
```
