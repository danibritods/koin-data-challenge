## Ingestão
Como nesse teste partimos de arquivos CSVs, eu criei a pata 00_raw para representar fontes externas que teriam os dados. Implementei uma função bem simples que apenas lê os arquivos, padroniza seus nomes e salva em parquet na camada bronze como ponto de entrada na pipeline. Também adicionei metadados de origem e data de ingestão para rastreabilidade e futuramente ingestão incremental.

## Achados

### orders
#### order_id
- Temos duplicatas simples e uma mais complicada no pedido "O00076". Diferente das outras, nele o amount está diferente entre as duplicatas. Nesse caso parece que o valor 999.99 é mais provável de ser um erro do que o 550.98. Vou lidar com esse erro na quarentena. 
order_id	customer_id	order_date	amount	payment_method	status
"O00076"	"C0028"	"2024-08-09"	"550.98"	"credit_card"	"refunded"
"O00076"	"C0028"	"2024-08-09"	"999.99"	"credit_card"	"refunded"

### customer_id
- Bem comportada, estou assumindo que seja obrigatória em todo pedido.

#### amount
- Padrão de ponto como separador decimal, duas exceções que usam vírgula: ["73,18", "681,55"].
- Três valores nullos. 
- Dois valores negativos. Talvez o pix cancelado possa ser um resarcimento? Parece mais provável ser erro. Vou confirmar antes de entregar mas a princípio também vou tratar essas linhas na quarentena.  
order_id	customer_id	order_date	amount	payment_method	status
"O00058"	"C0047"	"2024-08-22"	-476.93	"pix"	"cancelled"
"O00121"	"C0005"	"2024-07-31"	-608.82	"boleto"	"paid"

### order_date
- Três formatos de dados encontrados:
"%Y-%m-%d"
"%Y/%m/%d"
"%d-%m-%Y"

### status e payment_method
- Status e payment_method estão perfeitas, variáveis categóricas padronizadas, em lowercase, sem valores nulos e sem valores inesperados. Aqui eu decidi validar exatamente esse bom comportamento ao invés de silenciosamente padrozinhar possíveis variações. Assim, se no futuro o upstream alterar a captalização eu vou saber e posso investigar se outras mudanças podem ter ocorrido gerando schema drift.  
