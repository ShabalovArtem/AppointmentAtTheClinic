-- Web ЛР3: хеші демокористувачів із тією самою вартістю bcrypt (10), що й у нових облікових записів.
UPDATE app_user SET password_hash = crypt('patient-pass', gen_salt('bf', 10))
  WHERE id IN ('p-1001', 'p-1002', 'p-1003', 'p-1004', 'p-1005');
UPDATE app_user SET password_hash = crypt('registrar-pass', gen_salt('bf', 10)) WHERE id = 'u-registrar';
