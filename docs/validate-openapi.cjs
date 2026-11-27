const SwaggerParser = require("@apidevtools/swagger-parser");

SwaggerParser.validate(process.argv[2]).then(
  () => console.log("Admin OpenAPI contract is valid"),
  (error) => { console.error(error.message); process.exitCode = 1; },
);
