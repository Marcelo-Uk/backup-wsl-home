# dashboard.py
# Gera um dashboard executivo (PNG 1920x1080) usando apenas Pillow, com layout 7/12 + 5/12.
# Inclui: cabeçalho, status, bullets (F1/Acurácia), donut de resultados, impacto e recomendações.

from PIL import Image, ImageDraw, ImageFont

# =========================
# Configurações e dados
# =========================
W, H = 1920, 1080
MARGIN = 40
OUTFILE = "dashboard_exec_gatos.png"

# Paleta
C_STATUS_BAD = (198, 40, 40)
C_INFO = (2, 136, 209)
C_WARN = (249, 168, 37)
C_OK = (33, 150, 83)
C_TXT = (20, 20, 20)
C_TXT2 = (80, 80, 80)
C_BORDA = (224, 224, 224)
C_CARD = (250, 250, 250)
C_BG = (255, 255, 255)

# Métricas (edite aqui se precisar)
F1 = 0.628
ACC = 0.615
MIN_REF = 0.85
GOAL_REF = 0.92

TOTAL_IMGS = 2000
ACERTOS = 1230          # 61.5%
FALSOS = 420            # 21.0%
PERDIDOS = 350          # 17.5%

# =========================
# Helpers
# =========================
def get_font(size=28, bold=False):
    """Tenta carregar DejaVu Sans; se não existir, usa a fonte padrão do Pillow."""
    try:
        return ImageFont.truetype("DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf", size)
    except:
        return ImageFont.load_default()

def pct_br(x: float) -> str:
    return f"{x*100:.1f}%".replace(".", ",")

def int_br(n: int) -> str:
    return f"{n:,}".replace(",", ".")

# =========================
# FONTES (ALTERADO AQUI)
# =========================
TITLE = get_font(42, bold=True)  # antes: 50 (agora menor)
H1    = get_font(34, bold=True)
H2    = get_font(28, bold=True)
BODY  = get_font(24, bold=False)
SMALL = get_font(20, bold=False)

# Badge do status (novo)
BADGE = get_font(28, bold=True)  # antes estava usando H1 (34)

def rounded_rect(d: ImageDraw.ImageDraw, box, radius=14, fill=C_CARD, outline=C_BORDA, width=2):
    d.rounded_rectangle(box, radius=radius, fill=fill, outline=outline, width=width)

def text_wrap_draw(d, txt, x, y, font, color, max_w, line_gap=6):
    """Escreve texto com quebra automática para largura máxima."""
    words = txt.split()
    lines, cur = [], ""
    for w in words:
        test = (cur + " " + w).strip()
        if d.textlength(test, font=font) <= max_w:
            cur = test
        else:
            lines.append(cur)
            cur = w
    if cur:
        lines.append(cur)
    for i, line in enumerate(lines):
        d.text((x, y + i*(font.size+line_gap)), line, font=font, fill=color)
    return y + len(lines)*(font.size+line_gap)

def draw_header(d):
    d.text((MARGIN, 22), "Dashboard Executivo — App Reconhecimento de Gatos", font=TITLE, fill=C_TXT)
    # linhas de acento
    d.line((MARGIN, 92, MARGIN+240, 92), fill=C_OK, width=6)
    d.line((MARGIN+260, 92, MARGIN+420, 92), fill=C_WARN, width=6)
    d.line((MARGIN+440, 92, MARGIN+520, 92), fill=C_INFO, width=6)
    d.text((W-520, 36), "Versão 1.0  •  Avaliação Piloto", font=H2, fill=C_TXT)

def bullet_chart(d, x, y, w, h, value, min_ref, goal_ref, title, subtitle=None):
    """Bullet chart simples com faixas, barra de performance, meta e mínimo."""
    # Título (ALTERADO: sobe o texto pra ficar acima da barra)
    d.text((x, y - 44), title, font=H2, fill=C_TXT)  # antes: y-34

    # Base
    rounded_rect(d, (x, y, x+w, y+h), radius=10, fill=(242,242,242), outline=(210,210,210), width=2)

    # Faixas
    min_x = x + int(w * min_ref)
    goal_x = x + int(w * goal_ref)
    d.rectangle((x, y, min_x, y+h), fill=(235,235,235))
    d.rectangle((min_x, y, goal_x, y+h), fill=(220,220,220))
    d.rectangle((goal_x, y, x+w, y+h), fill=(235,235,235))

    # Desempenho
    perf_x = x + int(w * max(0, min(1, value)))
    d.rounded_rectangle((x, y+4, perf_x, y+h-4), radius=8, fill=(210,210,210))

    # Linhas meta (azul) e mínimo (tracejada)
    d.line((goal_x, y-6, goal_x, y+h+6), fill=C_INFO, width=3)
    for yy in range(y-4, y+h+4, 8):
        d.line((min_x, yy, min_x, min(yy+4, y+h+4)), fill=(120,120,120), width=2)

    # Percentual à direita
    label = pct_br(value)
    lw = d.textlength(label, font=H2)
    d.text((x+w - lw, y + h + 6), label, font=H2, fill=C_TXT)

    # Subtítulo
    if subtitle:
        text_wrap_draw(d, subtitle, x, y + h + 8 + H2.size + 6, SMALL, C_TXT2, w)

def donut(d, cx, cy, R, r, parts):
    """Desenha donut a partir de [(label, valor, cor), ...]."""
    total = sum(v for _, v, _ in parts)
    start = -90.0
    for _, val, color in parts:
        sweep = 360.0 * val / total if total else 0
        d.pieslice((cx-R, cy-R, cx+R, cy+R), start, start+sweep, fill=color, outline=(220,220,220))
        start += sweep
    # Furo
    d.ellipse((cx-r, cy-r, cx+r, cy+r), fill=C_CARD, outline=(230,230,230))

# =========================
# Renderização principal
# =========================
def main():
    img = Image.new("RGB", (W, H), C_BG)
    d = ImageDraw.Draw(img)

    draw_header(d)

    # Layout colunas
    usable_top = 120
    usable_h = H - usable_top - MARGIN
    col_gap = 24
    col_left_w = int((W - 2*MARGIN - col_gap) * 7/12)     # 7/12
    col_right_w = (W - 2*MARGIN - col_gap) - col_left_w   # 5/12
    left_x = MARGIN
    right_x = MARGIN + col_left_w + col_gap

    # Guias sutis
    d.rectangle((left_x,  usable_top, left_x+col_left_w,  usable_top+usable_h),  outline=C_BORDA, width=2)
    d.rectangle((right_x, usable_top, right_x+col_right_w, usable_top+usable_h), outline=C_BORDA, width=2)

    # -------- Coluna Esquerda --------
    y = usable_top + 18

    # Status
    card_h = 120
    rounded_rect(d, (left_x+16, y, left_x+col_left_w-16, y+card_h))
    d.text((left_x+36, y+20), "STATUS GERAL:", font=H1, fill=C_TXT)

    badge = "NÃO RECOMENDADO\nPARA PRODUÇÃO"
    text_wrap_draw(d, badge, left_x+360, y+18, BADGE, C_STATUS_BAD, col_left_w-420)  # (ALTERADO)

    d.text((left_x+36, y+74), "Motivo: F1 abaixo do mínimo (62,8% < 85%)", font=BODY, fill=C_TXT2)
    y += card_h + 24

    # F1
    bullet_chart(
        d, left_x+36, y, col_left_w-72, 42, F1, MIN_REF, GOAL_REF,
        "F1-Score (global)",
        "Valor atual: 62,8% | Mínimo: 85% | Meta: 92%"
    )
    y += 42 + 28 + SMALL.size + 16

    # Acurácia
    bullet_chart(
        d, left_x+36, y, col_left_w-72, 42, ACC, MIN_REF, GOAL_REF,
        "Acurácia",
        f"{int_br(ACERTOS)} acertos em {int_br(TOTAL_IMGS)} imagens · Taxa de erro: {pct_br(1-ACC)}"
    )
    y += 42 + 28 + SMALL.size + 16

    # Observações
    rounded_rect(d, (left_x+16, y, left_x+col_left_w-16, y+150))
    d.text((left_x+36, y+16), "Observações técnicas", font=H1, fill=C_TXT)
    d.text((left_x+48, y+64), "• F1 impactado por recall baixo (gatos perdidos).", font=BODY, fill=C_TXT2)
    d.text((left_x+48, y+100), "• Acurácia afetada por falsos positivos (ajustar limiares).", font=BODY, fill=C_TXT2)

    # -------- Coluna Direita --------
    ry = usable_top + 18

    # Donut
    card_h = 360
    rounded_rect(d, (right_x+16, ry, right_x+col_right_w-16, ry+card_h))
    d.text((right_x+36, ry+16), "Distribuição de resultados", font=H1, fill=C_TXT)

    cx, cy = right_x + 200, ry + 200
    R, r = 110, 60
    parts = [
        ("Acertos", ACERTOS, C_INFO),
        ("Falsos alarmes", FALSOS, C_WARN),
        ("Gatos perdidos", PERDIDOS, C_STATUS_BAD),
    ]
    donut(d, cx, cy, R, r, parts)

    # Texto no centro (2 linhas)
    nline = int_br(TOTAL_IMGS)
    w1 = d.textlength(nline, font=H2)
    w2 = d.textlength("imagens", font=SMALL)
    d.text((cx - w1/2, cy - 24), nline, font=H2, fill=C_TXT)
    d.text((cx - w2/2, cy + 4), "imagens", font=SMALL, fill=C_TXT2)

    # Legenda
    lx, ly = right_x + 380, ry + 70
    legend = [
        (parts[0][2], f"Acertos: {int_br(ACERTOS)} ({pct_br(ACERTOS/TOTAL_IMGS)})"),
        (parts[1][2], f"Falsos alarmes: {int_br(FALSOS)} ({pct_br(FALSOS/TOTAL_IMGS)})"),
        (parts[2][2], f"Gatos perdidos: {int_br(PERDIDOS)} ({pct_br(PERDIDOS/TOTAL_IMGS)})"),
    ]
    for color, text in legend:
        d.rectangle((lx, ly, lx+24, ly+24), fill=color, outline=(200,200,200))
        text_wrap_draw(d, text, lx+34, ly-2, BODY, C_TXT, col_right_w-430)
        ly += 44

    d.text((right_x+36, ry+card_h-36), "Prioridade: reduzir 'gatos perdidos' (melhorar recall).", font=SMALL, fill=C_TXT2)
    ry += card_h + 20

    # Impacto
    card_h = 180
    rounded_rect(d, (right_x+16, ry, right_x+col_right_w-16, ry+card_h))
    d.text((right_x+36, ry+16), "Impacto no negócio", font=H1, fill=C_TXT)
    ix, iy = right_x + 36, ry + 70
    d.text((ix, iy), "⭐ Satisfação do usuário estimada: 2,5 / 5", font=BODY, fill=C_TXT); iy += 40
    d.text((ix, iy), "📉 Churn projetado (1º mês): 40%", font=BODY, fill=C_TXT); iy += 40
    d.text((ix, iy), "🔴 Custo de suporte técnico: Alto", font=BODY, fill=C_TXT)

    ry += card_h + 20

    # Recomendações
    card_h = 210
    rounded_rect(d, (right_x+16, ry, right_x+col_right_w-16, ry+card_h))
    d.text((right_x+36, ry+16), "Recomendação final", font=H1, fill=C_TXT)
    ix, iy = right_x + 36, ry + 70
    wrap_w = col_right_w - 72
    iy = text_wrap_draw(d, "• Não liberar produção na versão atual.", ix, iy, BODY, C_TXT, wrap_w); iy += 10
    iy = text_wrap_draw(d, "• Focar em Recall: reduzir 'gatos perdidos' (thresholds, data augmentation).", ix, iy, BODY, C_TXT, wrap_w); iy += 10
    _  = text_wrap_draw(d, "• Reduzir falsos alarmes: ajustar trade-off precision/recall e amostras negativas.", ix, iy, BODY, C_TXT, wrap_w)

    # Rodapé
    d.text((MARGIN, H-30), "Gerado por Python (Pillow) — layout 16:9, colunas 7/12 + 5/12.", font=SMALL, fill=C_TXT2)

    img.save(OUTFILE)
    print(f"OK: {OUTFILE} gerado com sucesso.")

if __name__ == "__main__":
    main()
