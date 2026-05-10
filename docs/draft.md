## Ingestão
Como nesse teste partimos de arquivos CSVs, eu criei a pata 00_raw para representar fontes externas que teriam os dados. Implementei uma função bem simples que apenas lê os arquivos, padroniza seus nomes e salva em parquet na camada bronze como ponto de entrada na pipeline. Também adicionei metadados de origem e data de ingestão para rastreabilidade e futuramente ingestão incremental.

## Transformação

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
- Não é ressarcimento porque não há pedidos anteriores que justifiquem o estorno. Ainda que fosse não explica o boleto também ser negativo e estar com o status de paid.

### order_date
- Três formatos de dados encontrados:
"%Y-%m-%d"
"%Y/%m/%d"
"%d/%m/%Y"

### status e payment_method
- Status e payment_method estão perfeitas, variáveis categóricas padronizadas, em lowercase, sem valores nulos e sem valores inesperados. Aqui eu decidi validar exatamente esse bom comportamento ao invés de silenciosamente padrozinhar possíveis variações. Assim, se no futuro o upstream alterar a captalização eu vou saber e posso investigar se outras mudanças podem ter ocorrido gerando schema drift.  

## Customers 
O primeiro ponto nesse dataset é a presença de dados pessoais sensíveis, como nome, cpf, e-mail, telefone e endereço. Segundo a LGPD, podemos armazenar e processar esses dados se tivermos consentimento expresso dos titulares ou obrigação legal. Vou assumir consentimento e obrigação legal e seguir com a transformação. Para garantir a política de mínimo necessário para a realização de suas finalidades eu vou criar duas visões, uma para analytics sem os dados sensíveis e outra para operações com os dados sensíveis. Na prática essas tabelas teriam políticas de acesso distintas, talvez até uma mesma tabela com controle de colunas. 
Na tabela de analytics extrai a parte não sensível dos dados sensíveis: primeiro nome, ddd do celular e dominio do email. Também remobi o hash do cpf por não ver uso prátio desse dado em rotinas analíticas. 

### customer_id	
Temos quatro usuários duplicados:
1. C0005 tem uma inconsistência no email. Todos os outros dados são iguais inclusive a data de criação. É um caso que precisa ir para quarentena e ser revisado manualmente. Ambos os emails poderiam ser válidos.

2. C0015 tem uma inconsistência no número de telefone. Também com mesma data de crianção. Manualmente é possível inferir o telefone correto considerando a cidade e o DDD. Mas é uma regra ad-hoc, difícil de parametrizar, e propensa a imprecisão, logo, no que diz respeito a pipeline, quarentena. 

3. C0030 tem uma duplicata com email nulo e status inativo. O email é fácil de coalesce. Mas o status eu poderia tanto inferir que o inativo deve ser ignorado por ter um nulo no email quanto que o cliente tentou se descadastrar e seu registro está possivelmente em estado inválido, portanto, o dado deve ir para quarentena e eu deveria apurar melhor a situação desse cliente.

4. C0045 apresenta inconsistência no endereço. Poderia manter o mais recente, porém a data de criação é a mesma. Também vai pra quarentena. Sugeriria ao time de produto que adicionasse um timestamp para ajudar nesses casos de possível atualização de dados.


### cpf_hash
Apresenta duplicatas nas mesmas 4 entradas que o customer_id, o que é bom, significa que não há inconsistência de cpf, logo são chaves candidatas a primary key. Ou seja, uma coluna bem comportada.

### name	
Também presente nas quatro duplicatas, mas consistente em todas elas. Outra chave candidata. Porém, temos um novo problema aqui. Dois cadastros de usuário homônimos, com memo email, mesma cidade e estado apresenta números de telefones distintos, cpfs distintos, customer_id distintos, e status distintos. O registro mais antigo está ativo, o mais recente inativo. O fato do nome e email serem iguais me sugere que é a mesma pessoa com dois cadastros, com erro de digitação no cpf. Também é estranho que no registro antigo o DDD seja de 31 sendo o esdado RJ. Definitivamente um caso a ser investigado em quarentena.

### email	
Temos as mesmas quatro duplicatas, mais o caso de uma cliente com email nulo. Nesse caso eu preciso validar se a regra de negócio exige email para cadastro. Caso exija esse registro deve ir para quarentena, entraria em contato com o time de Sucesso do Cliente para tentarem obter o email a partir do telefone. Caso contrário, mantenho o campo nulo.

### phone	
Dois nulos, todos os outros valores apresentam os 11 digitos esperados. Precisaria validar qual a regra de negócio no que diz respeito a ser obrigatório. Vou assumir ser opcional assim como o email. 
Detalhe interessante é que os telefones aparenmente foram gerados de forma aleatória sem considerar o DDD do respectivo estado. Vou assumir que isso é um artefato do processo de geração de dados e que pode ser ignorado.

### city e state
Parecem bem coerentes. Sem nulos, sem cidade inconsistente com estado. Cidades capitalizadas e estados em uppercase. 

### created_at
Aqui temos dois nulos, ambos com status inativo, vou assimir que é um campo obrigatório e enviar para quarentena. Também temos alguns casos de datas formatos diversos, esses podemos tratar como fizemos com orders.

### status
Status estão perfeitos. Sem nulos, sem variações. Valores padronizados: 'active', 'inactive' e 'blocked'.

## Modeling
Aqui consolidamos nossas tabelas adicionando modelagens de fato e dimensão de modo a aplicar as regras de negócio e atender consultas de BI. 

### fact_orders
Criei uma coluna year_month para facilitar consultas por mês e ano, caso contrário teria que fazer a agregação no momento da consulta.

### dim_customers
Criei uma coluna para inferir o tipo de cliente (corporate, personal ou unknown) baseado no domínio do e-mail.